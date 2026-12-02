//! Port of packages/schema/src/coerce.ts at upstream 0b251093e.
//! early: needed by schema-compiler (validator.ts's CoercingValidator and its tests); task schema-coerce owns this file.
//!
//! Coercion: turns a loosely typed value (a model's tool call arguments, form input, query strings) into the value a
//! schema most likely meant, before it is checked. Only validators compiled with `{ coerce: true }` have it, and they
//! build it on their first coerce() or parse(); the check path never runs it.
//!
//! Three passes, in this order:
//! 1. Optional nulls: a `null` in an optional property whose schema rejects null is dropped, as if omitted.
//! 2. Conversion rules ported from TypeBox 1.3.27's Value.Convert (MIT), keyed on JSON Schema structure (`$ref`,
//!    `const`, `enum`, `anyOf`/`oneOf`, `allOf`, `type`, `items`/`prefixItems`, `properties`/`patternProperties`)
//!    instead of TypeBox's kind marks: `null` becomes "null" for a string, `"3.5"` becomes 3 for an integer, a single
//!    value becomes a one-item array, and a union takes the first branch whose conversion passes.
//! 3. Primitive coercion by `type` (also type arrays), as in Ajv's `coerceTypes`: what pass 2 left, for example a type
//!    array `["integer", "null"]`, or `""` for `null`.
//!
//! A value that cannot be coerced is left as it is; the check then reports it.
//!
//! Every pass is copy-on-write: an object or array is copied only when one of its members changes, so an unchanged
//! value comes back equal to the input and the input is never modified. All passes walk the same keywords for
//! members: `properties`, then `patternProperties`, then `additionalProperties` for keys neither names; tuple items by
//! `prefixItems` (or a draft-7 `items` array), the rest by `items`. Draft 7's `additionalItems` is not coerced.
//!
//! Deviations:
//! - Values are `serde_json::Value` and every pass returns an owned value. Where upstream compares results with
//!   `===` (an object by reference), Rust compares them by value (`deep_equal`); copy-on-write makes the two agree.
//! - The re-entry stack and the memo compare values by value where upstream compares objects by reference, so two
//!   equal objects at the same node count as one pair. The stack keeps a hash of each value (`value_hash`) and
//!   compares values in full only when their hashes match.
//! - `undefined` and bigints have no `serde_json::Value`: the `bigint` and `undefined` types convert nothing, and
//!   `tryString`/`tryNumber`/`tryBoolean`/`tryNull` have no bigint or undefined branch. `tryBigInt` and
//!   `tryUndefined` are not ported.
//! - The passes add stack as they recurse (`checks::grow`), and `passes` turns a check that recurses past
//!   `checks::MAX_DEPTH` into `None`, as upstream's catch turns its RangeError into undefined. The validator refuses
//!   values nested deeper than `MAX_DEPTH` before coercing them (validator.rs).
//! - A `patternProperties` key that is no regular expression is skipped; upstream's coerce() throws its SyntaxError.
//!   compile() rejects such a key wherever the check reads it, so the coercer meets one only where it walks a keyword
//!   the draft ignores: `prefixItems` under draft 7.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::checks::{catch_empty_slots, catch_overflow, deep_equal, grow, strict_equal};
use crate::compiler::Compiler;
use crate::resolver::{is_schema_object, node_key};
use crate::shared::{SharedRegex, js_entries, js_keys, shared_regex};
use crate::types::{CompileError, SchemaObject};

static EMPTY: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);

/// Coerces values for one compiled schema.
pub struct Coercer<'a> {
    c: Compiler<'a>,
    schema: &'a Value,
    /// The (schema node, value) pairs pass 2 is converting through a re-entry point, as a stack. Conversion can enter
    /// a node again with the same value only through a `$ref` or by wrapping a single value into an array: a
    /// recursive schema that meets a value no branch accepts would convert it without end. A pair already on the
    /// stack leaves the value unchanged. Only those two points push, so schemas without references or wraps pay
    /// nothing.
    /// Each value is kept with its `value_hash`, so a deeply nested value is compared in full only with an equal one.
    entered: Vec<(*const Value, u64, Value)>,
    /// How often a re-entry was cut short in this coerce() call; results computed across one are not memoized.
    cuts: usize,
    /// Results of `$ref` targets by (node, value) within one coerce() call: a recursive union whose branches all
    /// convert the same children (and all fail) would convert them once per branch, exponentially in the depth.
    /// Keyed by the node's address and the value's JSON text.
    memo: Option<HashMap<(*const Value, String), Value>>,
}

impl<'a> Coercer<'a> {
    pub fn new(mut compiler: Compiler<'a>, schema: &'a Value) -> Result<Self, CompileError> {
        compiler.root()?;
        Ok(Self {
            c: compiler,
            schema,
            entered: Vec::new(),
            cuts: 0,
            memo: None,
        })
    }

    /// `value` coerced: a copy along the changed paths only, or `value` itself when nothing changes.
    pub fn coerce(&mut self, value: &Value) -> Value {
        let base = self.c.r.root_base.clone();
        let schema = self.schema;
        let without_nulls = self.drop_optional_nulls(value, schema, &base);
        let converted = self.convert_only(&without_nulls);
        self.coerce_types(&converted, schema, &base)
    }

    /// Pass 2 alone, as TypeBox's `Value.Convert` (the TypeBox conformance tests run it).
    pub fn convert_only(&mut self, value: &Value) -> Value {
        let base = self.c.r.root_base.clone();
        let schema = self.schema;
        let result = self.convert(schema, &base, value);
        self.memo = None;
        self.cuts = 0;
        result
    }

    /// `node` converted for `value` at a re-entry point: unchanged when that pair is already being converted.
    fn reenter(&mut self, node: &'a Value, base: &str, value: &Value, memoize: bool) -> Value {
        let key = node_key(node);
        let hash = value_hash(value);
        if self
            .entered
            .iter()
            .any(|(n, h, v)| *n == key && *h == hash && same_value(v, value))
        {
            self.cuts += 1;
            return value.clone();
        }
        let memo_key = memoize.then(|| (key, pi_js::stringify(value)));
        if let (Some(memo), Some(memo_key)) = (&self.memo, &memo_key)
            && let Some(result) = memo.get(memo_key)
        {
            return result.clone();
        }
        let cuts = self.cuts;
        self.entered.push((key, hash, value.clone()));
        let result = self.convert(node, base, value);
        self.entered.pop();
        if let Some(memo_key) = memo_key
            && self.cuts == cuts
        {
            self.memo
                .get_or_insert_with(HashMap::new)
                .insert(memo_key, result.clone());
        }
        result
    }

    /// Whether `value` passes the schema `node`; `None` when `node` cannot be compiled.
    fn passes(&mut self, node: &'a Value, base: &str, value: &Value) -> Option<bool> {
        let base = self.base_of(node, base);
        // Upstream's catch also covers the call: a check built on a node that failed to build throws, and so does
        // one that recurses past the call stack.
        let check = self.c.check(node, &base).ok()?;
        catch_empty_slots(|| catch_overflow(|| check(value)))?.ok()
    }

    fn base_of(&mut self, node: &'a Value, base: &str) -> String {
        if is_schema_object(node) {
            self.c.r.base_for(node, base)
        } else {
            base.to_string()
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Pass 1: optional nulls
    // ---------------------------------------------------------------------------------------------------------------

    fn drop_optional_nulls(&mut self, value: &Value, schema: &'a Value, base: &str) -> Value {
        grow(|| self.drop_optional_nulls_step(value, schema, base))
    }

    fn drop_optional_nulls_step(&mut self, value: &Value, schema: &'a Value, base: &str) -> Value {
        let Some(s) = schema.as_object() else {
            return value.clone();
        };
        let b = self.base_of(schema, base);
        if let Value::Array(items) = value {
            return map_items(items, |item, i| match item_schema_at(s, i) {
                None => item.clone(),
                Some(item_schema) => self.drop_optional_nulls(item, item_schema, &b),
            });
        }
        let Some(object) = value.as_object() else {
            return value.clone();
        };
        let properties = schema_object(s.get("properties"));
        let patterns = patterns_of(s.get("patternProperties"));
        let additional = s
            .get("additionalProperties")
            .filter(|a| is_schema_object(a));
        if patterns.is_empty()
            && additional.is_none()
            && !s.get("properties").is_some_and(is_schema_object)
        {
            return value.clone();
        }
        let required: Vec<&str> = match s.get("required") {
            Some(Value::Array(required)) => required.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        let mut out: Option<Map<String, Value>> = None;
        for (key, property) in js_entries(properties) {
            let Some(current) = object.get(key) else {
                continue;
            };
            let is_ref = property.get("$ref").is_some_and(Value::is_string);
            if current.is_null()
                && !required.contains(&key.as_str())
                && !is_ref
                && self.passes(property, &b, &Value::Null) == Some(false)
            {
                out.get_or_insert_with(|| object.clone()).shift_remove(key);
                continue;
            }
            let next = self.drop_optional_nulls(current, property, &b);
            set(&mut out, object, key, next);
        }
        // Values of pattern and additional properties are walked for their own optional nulls; the keys themselves
        // are not optional properties, so they stay.
        if !patterns.is_empty() || additional.is_some() {
            for key in js_keys(object) {
                let mut matched = properties.contains_key(key);
                for (pattern, item) in &patterns {
                    if !pattern.test(key) {
                        continue;
                    }
                    matched = true;
                    let Some(current) = out.as_ref().unwrap_or(object).get(key).cloned() else {
                        continue;
                    };
                    let next = self.drop_optional_nulls(&current, item, &b);
                    set(&mut out, object, key, next);
                }
                if !matched && let Some(additional) = additional {
                    let next = self.drop_optional_nulls(&object[key], additional, &b);
                    set(&mut out, object, key, next);
                }
            }
        }
        out.map_or_else(|| value.clone(), Value::Object)
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Pass 2: TypeBox's conversion rules
    // ---------------------------------------------------------------------------------------------------------------

    fn convert(&mut self, node: &'a Value, base: &str, value: &Value) -> Value {
        grow(|| self.convert_step(node, base, value))
    }

    fn convert_step(&mut self, node: &'a Value, base: &str, value: &Value) -> Value {
        let Some(n) = node.as_object() else {
            return value.clone();
        };
        let b = self.base_of(node, base);
        if let Some(Value::String(r#ref)) = n.get("$ref") {
            let Ok(target) = self.c.r.resolve(r#ref, &b) else {
                return value.clone();
            };
            return if is_schema_object(target.node) {
                self.reenter(target.node, &target.base, value, true)
            } else {
                value.clone()
            };
        }
        self.convert_node(node, n, &b, value)
    }

    /// One schema node's conversion: its first keyword among `const`, `enum`, the unions, `allOf` and `type`.
    fn convert_node(
        &mut self,
        node: &'a Value,
        n: &'a SchemaObject,
        b: &str,
        value: &Value,
    ) -> Value {
        if let Some(literal) = n.get("const") {
            return convert_literal(literal, value).unwrap_or_else(|| value.clone());
        }
        if let Some(Value::Array(values)) = n.get("enum") {
            return self.convert_enum(node, values, b, value);
        }
        // A union or intersection node may also declare members (plain JSON Schema; TypeBox's never do): they convert
        // after the branches.
        if let Some(Value::Array(branches)) = n.get("anyOf") {
            return self.convert_union(node, branches, b, value);
        }
        if let Some(Value::Array(branches)) = n.get("oneOf") {
            return self.convert_union(node, branches, b, value);
        }
        if let Some(Value::Array(members)) = n.get("allOf") {
            let mut next = value.clone();
            for member in members {
                next = self.convert(member, b, &next);
            }
            return self.convert_members(node, b, &next);
        }
        match n.get("type") {
            Some(Value::String(t)) => match t.as_str() {
                "string" => try_string(value).unwrap_or_else(|| value.clone()),
                "number" => try_number(value).map_or_else(|| value.clone(), number),
                "integer" => try_number(value).map_or_else(|| value.clone(), |n| number(n.trunc())),
                "boolean" => try_boolean(value).map_or_else(|| value.clone(), Value::Bool),
                "null" => try_null(value).unwrap_or_else(|| value.clone()),
                "array" => self.convert_array(node, b, value),
                "object" => self.convert_object(node, b, value),
                // "bigint" and "undefined": no serde_json::Value is a bigint or undefined.
                _ => value.clone(),
            },
            None => {
                if n.contains_key("properties") || n.contains_key("patternProperties") {
                    return self.convert_object(node, b, value);
                }
                if n.contains_key("items") || n.contains_key("prefixItems") {
                    return self.convert_array(node, b, value);
                }
                value.clone()
            }
            Some(_) => value.clone(),
        }
    }

    /// An enum is a union of its values: a member stays, else the first value the input converts to.
    fn convert_enum(
        &mut self,
        node: &'a Value,
        values: &'a [Value],
        base: &str,
        value: &Value,
    ) -> Value {
        if values.iter().any(|member| strict_equal(member, value)) {
            return value.clone();
        }
        for member in values {
            if let Some(candidate) = convert_literal(member, value)
                && self.passes(node, base, &candidate) == Some(true)
            {
                return candidate;
            }
        }
        value.clone()
    }

    /// A value one branch accepts stays; else the first branch's conversion that the whole union accepts. Branches
    /// are converted in order and only until one is accepted, so a later recursive branch is not entered needlessly.
    /// A node that also declares members (plain JSON Schema; TypeBox's never do) converts them into each candidate
    /// before it is checked, so a branch is not discarded for a sibling property that is converted after it.
    fn convert_union(
        &mut self,
        node: &'a Value,
        branches: &'a [Value],
        base: &str,
        value: &Value,
    ) -> Value {
        for branch in branches {
            if self.passes(branch, base, value) == Some(true) {
                return self.convert_members(node, base, value);
            }
        }
        for branch in branches {
            let converted = self.convert(branch, base, value);
            let candidate = self.convert_members(node, base, &converted);
            if self.passes(node, base, &candidate) == Some(true) {
                return candidate;
            }
        }
        self.convert_members(node, base, value)
    }

    /// The object members of a union or intersection node, when it declares any.
    fn convert_members(&mut self, node: &'a Value, base: &str, value: &Value) -> Value {
        let declares = node.get("properties").is_some()
            || node.get("patternProperties").is_some()
            || node.get("additionalProperties").is_some();
        if declares {
            self.convert_object(node, base, value)
        } else {
            value.clone()
        }
    }

    fn convert_array(&mut self, node: &'a Value, base: &str, value: &Value) -> Value {
        let prefix = match (node.get("items"), node.get("prefixItems")) {
            (Some(Value::Array(items)), _) => Some(items),
            (_, Some(Value::Array(prefix))) => Some(prefix),
            _ => None,
        };
        if let Some(prefix) = prefix {
            // A tuple converts its items and never wraps a single value.
            let Value::Array(items) = value else {
                return value.clone();
            };
            let rest = node.get("items").filter(|items| !items.is_array());
            return map_items(items, |item, i| match prefix.get(i).or(rest) {
                None => item.clone(),
                Some(schema) => self.convert(schema, base, item),
            });
        }
        if let Value::Array(items) = value {
            return match node.get("items") {
                None => value.clone(),
                Some(schema) => map_items(items, |item, _| self.convert(schema, base, item)),
            };
        }
        // The wrapped single value is converted by the item schema with the same value: a re-entry point.
        match node.get("items") {
            Some(item) if is_schema_object(item) => {
                Value::Array(vec![self.reenter(item, base, value, false)])
            }
            _ => Value::Array(vec![value.clone()]),
        }
    }

    fn convert_object(&mut self, node: &'a Value, base: &str, value: &Value) -> Value {
        let Some(object) = value.as_object() else {
            return value.clone();
        };
        let properties = schema_object(node.get("properties"));
        let patterns = patterns_of(node.get("patternProperties"));
        let additional = node
            .get("additionalProperties")
            .filter(|a| is_schema_object(a));
        let mut out: Option<Map<String, Value>> = None;
        for (key, current) in js_entries(object) {
            let mut next = current.clone();
            let mut matched = false;
            if let Some(property) = properties.get(key) {
                matched = true;
                next = self.convert(property, base, &next);
            }
            for (pattern, schema) in &patterns {
                if !pattern.test(key) {
                    continue;
                }
                matched = true;
                next = self.convert(schema, base, &next);
            }
            if !matched && let Some(additional) = additional {
                next = self.convert(additional, base, &next);
            }
            if !same_value(&next, current) {
                out.get_or_insert_with(|| object.clone())
                    .insert(key.clone(), next);
            }
        }
        out.map_or_else(|| value.clone(), Value::Object)
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Pass 3: primitive coercion by type
    // ---------------------------------------------------------------------------------------------------------------

    fn coerce_types(&mut self, value: &Value, schema: &'a Value, base: &str) -> Value {
        grow(|| self.coerce_types_step(value, schema, base))
    }

    fn coerce_types_step(&mut self, value: &Value, schema: &'a Value, base: &str) -> Value {
        let Some(s) = schema.as_object() else {
            return value.clone();
        };
        let b = self.base_of(schema, base);
        let mut next = value.clone();
        if let Some(Value::Array(members)) = s.get("allOf") {
            for member in members {
                next = self.coerce_types(&next, member, &b);
            }
        }
        if let Some(Value::Array(branches)) = s.get("anyOf") {
            next = self.coerce_union(&next, branches, &b);
        }
        if let Some(Value::Array(branches)) = s.get("oneOf") {
            next = self.coerce_union(&next, branches, &b);
        }
        let types = types_of(s);
        let matches_union_member = types.len() > 1 && types.iter().any(|t| matches_type(&next, t));
        if !types.is_empty() && !matches_union_member {
            for t in &types {
                let candidate = coerce_primitive(&next, t);
                if !same_value(&candidate, &next) {
                    next = candidate;
                    break;
                }
            }
        }
        if types.contains(&"object")
            && let Value::Object(object) = &next
        {
            next = self.coerce_properties(object, s, &b).unwrap_or(next);
        }
        if types.contains(&"array")
            && let Value::Array(items) = &next
        {
            next = self.coerce_items(items, s, &b);
        }
        next
    }

    fn coerce_union(&mut self, value: &Value, branches: &'a [Value], base: &str) -> Value {
        for branch in branches {
            if self.passes(branch, base, value) == Some(true) {
                return value.clone();
            }
        }
        for branch in branches {
            let coerced = self.coerce_types(value, branch, base);
            if self.passes(branch, base, &coerced) == Some(true) {
                return coerced;
            }
        }
        value.clone()
    }

    /// The object's properties coerced; `None` when nothing changes.
    fn coerce_properties(
        &mut self,
        value: &Map<String, Value>,
        schema: &'a SchemaObject,
        base: &str,
    ) -> Option<Value> {
        let properties = schema_object(schema.get("properties"));
        let patterns = patterns_of(schema.get("patternProperties"));
        let additional = schema
            .get("additionalProperties")
            .filter(|a| is_schema_object(a));
        let mut out: Option<Map<String, Value>> = None;
        for (key, property) in js_entries(properties) {
            if let Some(current) = value.get(key) {
                let next = self.coerce_types(current, property, base);
                set(&mut out, value, key, next);
            }
        }
        for key in js_keys(value) {
            let mut matched = properties.contains_key(key);
            for (pattern, item) in &patterns {
                if !pattern.test(key) {
                    continue;
                }
                matched = true;
                let current = out.as_ref().unwrap_or(value)[key].clone();
                let next = self.coerce_types(&current, item, base);
                set(&mut out, value, key, next);
            }
            if !matched && let Some(additional) = additional {
                let next = self.coerce_types(&value[key], additional, base);
                set(&mut out, value, key, next);
            }
        }
        out.map(Value::Object)
    }

    fn coerce_items(&mut self, value: &[Value], schema: &'a SchemaObject, base: &str) -> Value {
        map_items(value, |item, i| match item_schema_at(schema, i) {
            Some(item_schema) if is_schema_object(item_schema) => {
                self.coerce_types(item, item_schema, base)
            }
            _ => item.clone(),
        })
    }
}

/// Sets `key` of the copy-on-write object `out` (a copy of `value`) to `next`, copying only on the first change.
fn set(out: &mut Option<Map<String, Value>>, value: &Map<String, Value>, key: &str, next: Value) {
    let current = out.as_ref().unwrap_or(value).get(key);
    if current.is_some_and(|current| same_value(&next, current)) {
        return;
    }
    out.get_or_insert_with(|| value.clone())
        .insert(key.to_string(), next);
}

/// `===` on results: primitives by value; arrays and objects by value too, since copy-on-write returns an unchanged
/// object equal to its input.
fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Array(_), Value::Array(_)) | (Value::Object(_), Value::Object(_)) => {
            deep_equal(a, b)
        }
        _ => strict_equal(a, b),
    }
}

/// Rust-only: a hash that values equal by `same_value` share: numbers by their f64 value (`0` and `-0` alike),
/// objects whatever their key order.
fn value_hash(value: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::hash::DefaultHasher::new();
    match value {
        Value::Null => 0u8.hash(&mut hasher),
        Value::Bool(b) => (1u8, b).hash(&mut hasher),
        Value::Number(n) => {
            let n = n.as_f64().unwrap_or(f64::NAN);
            (2u8, if n == 0.0 { 0 } else { n.to_bits() }).hash(&mut hasher);
        }
        Value::String(s) => (3u8, s).hash(&mut hasher),
        Value::Array(items) => {
            4u8.hash(&mut hasher);
            grow(|| {
                items
                    .iter()
                    .for_each(|item| value_hash(item).hash(&mut hasher))
            });
        }
        Value::Object(members) => {
            let sum = grow(|| {
                members.iter().fold(0u64, |sum, (key, member)| {
                    let mut entry = std::hash::DefaultHasher::new();
                    (key, value_hash(member)).hash(&mut entry);
                    sum.wrapping_add(entry.finish())
                })
            });
            (5u8, sum).hash(&mut hasher);
        }
    }
    hasher.finish()
}

fn schema_object(value: Option<&Value>) -> &Map<String, Value> {
    match value {
        Some(Value::Object(map)) => map,
        _ => &EMPTY,
    }
}

fn patterns_of(value: Option<&Value>) -> Vec<(Arc<SharedRegex>, &Value)> {
    js_entries(schema_object(value))
        .filter_map(|(pattern, schema)| shared_regex(pattern).ok().map(|regex| (regex, schema)))
        .collect()
}

/// The schema of an array's item at `index`: a tuple's (`prefixItems`, or a draft-7 `items` array) for its prefix,
/// `items` after `prefixItems`, or `items` for every item. `None` when nothing applies.
fn item_schema_at(schema: &SchemaObject, index: usize) -> Option<&Value> {
    if let Some(Value::Array(items)) = schema.get("items") {
        return items.get(index);
    }
    if let Some(Value::Array(prefix)) = schema.get("prefixItems")
        && index < prefix.len()
    {
        return Some(&prefix[index]);
    }
    schema.get("items")
}

/// `items` mapped by `map`; an equal array when every item maps to itself.
fn map_items(items: &[Value], mut map: impl FnMut(&Value, usize) -> Value) -> Value {
    let mut out: Option<Vec<Value>> = None;
    for (i, item) in items.iter().enumerate() {
        let next = map(item, i);
        if same_value(&next, item) {
            continue;
        }
        out.get_or_insert_with(|| items.to_vec())[i] = next;
    }
    Value::Array(out.unwrap_or_else(|| items.to_vec()))
}

// -------------------------------------------------------------------------------------------------------------------
// TypeBox's conversions of one value (value/convert/try in TypeBox 1.3.27): a result, or None when there is none
// -------------------------------------------------------------------------------------------------------------------

/// A literal (`const`, an enum value) taken from a value of another type that converts to exactly it; `None` when
/// the value stays as it is.
fn convert_literal(literal: &Value, value: &Value) -> Option<Value> {
    if strict_equal(literal, value) {
        return None;
    }
    let result = match literal {
        Value::String(_) => try_string(value),
        Value::Number(_) => try_number(value).map(number),
        Value::Bool(_) => try_boolean(value).map(Value::Bool),
        _ => None,
    };
    result.filter(|result| strict_equal(result, literal))
}

fn try_string(value: &Value) -> Option<Value> {
    match value {
        Value::Bool(b) => Some(Value::String(b.to_string())),
        Value::Number(n) => Some(Value::String(pi_js::number_to_string(as_f64(n)))),
        Value::Null => Some(Value::String("null".into())),
        Value::String(_) => Some(value.clone()),
        _ => None,
    }
}

const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

fn try_number(value: &Value) -> Option<f64> {
    match value {
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        Value::Number(n) => Some(as_f64(n)),
        Value::Null => Some(0.0),
        Value::String(s) => {
            let coerced = pi_js::string_to_number(s);
            if coerced.is_finite() {
                return Some(coerced);
            }
            let lowercase = s.to_lowercase();
            if lowercase == "false" {
                return Some(0.0);
            }
            if lowercase == "true" {
                return Some(1.0);
            }
            big_int_of_string(s).filter(|big| big.abs() <= MAX_SAFE_INTEGER)
        }
        _ => None,
    }
}

/// TypeBox's TryBigInt of a string: `12n`, `12.5` (truncated) or `12`; true and false are not reached from
/// tryNumber. The bigint is returned as a number: only values within the safe integers are used.
fn big_int_of_string(value: &str) -> Option<f64> {
    let (negative, digits) = match value.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, value),
    };
    let integer = |s: &str| {
        !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) && (s == "0" || !s.starts_with('0'))
    };
    let whole = if let Some(int) = digits.strip_suffix('n') {
        integer(int).then_some(int)?
    } else if let Some((int, fraction)) = digits.split_once('.') {
        (integer(int) && !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit()))
            .then_some(int)?
    } else {
        integer(digits).then_some(digits)?
    };
    let n: f64 = whole.parse().ok()?;
    Some(if negative { -n } else { n })
}

fn try_boolean(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => {
            let n = as_f64(n);
            if n == 0.0 {
                Some(false)
            } else if n == 1.0 {
                Some(true)
            } else {
                None
            }
        }
        Value::Null => Some(false),
        Value::String(s) => {
            let lowercase = s.to_lowercase();
            if lowercase == "false" || s == "0" {
                Some(false)
            } else if lowercase == "true" || s == "1" {
                Some(true)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn try_null(value: &Value) -> Option<Value> {
    match value {
        Value::Bool(b) => (!b).then_some(Value::Null),
        Value::Number(n) => (as_f64(n) == 0.0).then_some(Value::Null),
        Value::Null => Some(Value::Null),
        Value::String(s) => {
            let lowercase = s.to_lowercase();
            (lowercase == "undefined" || lowercase == "null" || s.is_empty() || s == "0")
                .then_some(Value::Null)
        }
        _ => None,
    }
}

// -------------------------------------------------------------------------------------------------------------------
// Primitive coercion by type (pass 3)
// -------------------------------------------------------------------------------------------------------------------

fn types_of(schema: &SchemaObject) -> Vec<&str> {
    match schema.get("type") {
        Some(Value::String(t)) => vec![t.as_str()],
        Some(Value::Array(types)) => types.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

fn matches_type(value: &Value, t: &str) -> bool {
    match t {
        "number" => value.is_number(),
        "integer" => value.as_number().is_some_and(|n| as_f64(n).fract() == 0.0),
        "boolean" => value.is_boolean(),
        "string" => value.is_string(),
        "null" => value.is_null(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        // "bigint" and "undefined": no serde_json::Value is a bigint or undefined.
        _ => false,
    }
}

fn coerce_primitive(value: &Value, t: &str) -> Value {
    match t {
        "number" | "integer" => {
            match value {
                Value::Null => return number(0.0),
                Value::String(s) if !pi_js::trim(s).is_empty() => {
                    let parsed = pi_js::string_to_number(s);
                    let ok = if t == "number" {
                        parsed.is_finite()
                    } else {
                        parsed.is_finite() && parsed.fract() == 0.0
                    };
                    if ok {
                        return number(parsed);
                    }
                }
                Value::Bool(b) => return number(if *b { 1.0 } else { 0.0 }),
                _ => {}
            }
            value.clone()
        }
        "boolean" => match value {
            Value::Null => Value::Bool(false),
            Value::String(s) if s == "true" => Value::Bool(true),
            Value::String(s) if s == "false" => Value::Bool(false),
            Value::Number(n) if as_f64(n) == 1.0 => Value::Bool(true),
            Value::Number(n) if as_f64(n) == 0.0 => Value::Bool(false),
            _ => value.clone(),
        },
        "string" => match value {
            Value::Null => Value::String(String::new()),
            Value::Number(n) => Value::String(pi_js::number_to_string(as_f64(n))),
            Value::Bool(b) => Value::String(b.to_string()),
            _ => value.clone(),
        },
        "null" => match value {
            Value::String(s) if s.is_empty() => Value::Null,
            Value::Number(n) if as_f64(n) == 0.0 => Value::Null,
            Value::Bool(false) => Value::Null,
            _ => value.clone(),
        },
        _ => value.clone(),
    }
}

// -------------------------------------------------------------------------------------------------------------------
// Rust-only: JavaScript numbers
// -------------------------------------------------------------------------------------------------------------------

fn as_f64(n: &serde_json::Number) -> f64 {
    n.as_f64().unwrap_or(f64::NAN)
}

/// A JavaScript number as a JSON value: a whole number as an integer, as JavaScript writes 1 (not 1.0). `-0` stays a
/// float: an integer has no negative zero, and `Object.is(-0, 0)` is false (`Number("-0")` is `-0`).
/// `pi_js::stringify` writes it as `0`, as `JSON.stringify` does.
fn number(n: f64) -> Value {
    if n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER && !(n == 0.0 && n.is_sign_negative()) {
        #[allow(clippy::cast_possible_truncation)]
        return Value::from(n as i64);
    }
    serde_json::Number::from_f64(n).map_or(Value::Null, Value::Number)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_big_int_strings_as_javascript_does() {
        assert_eq!(big_int_of_string("12n"), Some(12.0));
        assert_eq!(big_int_of_string("012"), None);
    }

    #[test]
    fn keeps_negative_zero_and_writes_it_as_zero() {
        let negative_zero = number(-0.0);
        assert!(negative_zero.as_f64().is_some_and(f64::is_sign_negative));
        assert_eq!(pi_js::stringify(&negative_zero), "0");
        assert_eq!(number(0.0), Value::from(0));
    }
}
