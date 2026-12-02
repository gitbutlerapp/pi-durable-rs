//! Port of packages/schema/src/explain.ts at upstream 0b251093e.
//! early: needed by schema-core
//!
//! Errors of a failed value: a walk over the schema that reports each failing keyword at the value it failed on.
//! It runs only for values that failed the check, using the compiler's checks for subschemas.
//!
//! Deviations: values are `serde_json::Value`, so the branches for a Uint8Array, a bigint and a property set to
//! `undefined` never apply (walk_bytes stays for the structure but nothing calls it). The memo is keyed by the
//! addresses of the `$ref` target and the value, which stay fixed during one errors() call, where upstream keys by
//! object identity. walk_unevaluated asks the compiler for the annotating check of the node without some keywords
//! (`Compiler::annotating_without`) instead of building a copy of the node, since the compiler caches by address.
//!
//! Rust-only: a step through a `$ref` counts towards `checks::MAX_DEPTH` (`checks::deeper`); past it the walk stops
//! and the validator's errors() fails with `StackOverflow`, where upstream's walk throws a RangeError.

use std::collections::HashMap;

use pi_js::{number_to_string, stringify, utf16_len};
use serde_json::Value;

use crate::annotations::new_annotations;
use crate::checks::{
    NEVER, TYPE_CHECKS, code_points, const_check, contains_check, deeper, enum_check, is_multiple,
    is_object, js_string, strict_equal, unique_check,
};
use crate::compiler::Compiler;
use crate::resolver::is_schema_object;
use crate::shared::{js_entries, js_keys, js_order, shared_regex};
use crate::types::{CompileError, Draft, SchemaObject, ValidationError};

/// The errors of a `$ref` target for one value, with the path they were found at.
struct Known {
    path: String,
    errors: Vec<ValidationError>,
}

/// Explains failures of one compiled schema.
pub struct Explainer<'a> {
    c: Compiler<'a>,
    schema: &'a Value,
    /// The errors of `$ref` targets for object values, within one errors() call: a recursive union explains each branch
    /// to pick the one to blame, and every branch would explain the same children again, exponentially in the depth.
    ///
    /// Keyed by the addresses of the target node and the value.
    memo: Option<HashMap<(usize, usize), Known>>,
}

impl<'a> Explainer<'a> {
    pub fn new(mut compiler: Compiler<'a>, schema: &'a Value) -> Result<Self, CompileError> {
        compiler.root()?;
        Ok(Self {
            c: compiler,
            schema,
            memo: None,
        })
    }

    /// The errors of `value`, at least one (`value` failed the check).
    pub fn errors(&mut self, value: &Value) -> Vec<ValidationError> {
        let mut out = Vec::new();
        let schema = self.schema;
        let root_base = self.c.r.root_base.clone();
        let result = self.walk(schema, &root_base, value, "", &mut out);
        self.memo = None;
        result.expect("the schema compiled");
        if out.is_empty() {
            out.push(ValidationError {
                path: String::new(),
                keyword: "schema".into(),
                message: "invalid".into(),
            });
        }
        out
    }

    fn ok(&mut self, node: &'a Value, base: &str, v: &Value) -> Result<bool, CompileError> {
        Ok((self.c.check(node, base)?)(v))
    }

    // For $dynamicRef schemas this check runs outside the original dynamic scope, so their errors are approximate.
    fn walk(
        &mut self,
        node: &'a Value,
        base: &str,
        v: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        if *node == Value::Bool(true) {
            return Ok(());
        }
        if *node == Value::Bool(false) {
            push(out, "false", "no value is allowed here".into(), path);
            return Ok(());
        }
        if !is_schema_object(node) {
            return Ok(());
        }
        let Some(n) = node.as_object() else {
            return Ok(());
        };
        let b = self.c.r.base_for(node, base);
        if self.ok(node, &b, v)? {
            return Ok(());
        }
        let start = out.len();
        if self.c.draft == Draft::Draft7
            && let Some(Value::String(r)) = n.get("$ref")
        {
            return self.walk_ref(r, &b, v, path, out);
        }
        if let Some(t) = n.get("type") {
            let types = match t {
                Value::Array(types) => types.as_slice(),
                t => std::slice::from_ref(t),
            };
            let checks: Vec<_> = types
                .iter()
                .map(|t| {
                    t.as_str()
                        .and_then(|t| TYPE_CHECKS.get(t))
                        .unwrap_or(&*NEVER)
                        .clone()
                })
                .collect();
            if !checks.iter().any(|check| check(v)) {
                push(
                    out,
                    "type",
                    format!("expected {}, got {}", js_join(types, " or "), type_name(v)),
                    path,
                );
                return Ok(());
            }
        }
        if let Some(Value::Array(values)) = n.get("enum")
            && !enum_check(values)(v)
        {
            push(
                out,
                "enum",
                format!("expected one of {}", list_values(values)),
                path,
            );
        }
        if let Some(value) = n.get("const")
            && !const_check(value)(v)
        {
            push(out, "const", format!("expected {}", stringify(value)), path);
        }
        if let Value::String(s) = v
            && n.get("type").and_then(Value::as_str) != Some("bytes")
        {
            self.walk_string(n, s, path, out)?;
        }
        // Upstream walks a Uint8Array with walkBytes here; no Value is one.
        if let Some(x) = v.as_f64() {
            self.walk_number(n, x, path, out);
        }
        if is_object(v) {
            self.walk_object(n, &b, v, path, out)?;
        }
        if v.is_array() {
            self.walk_array(n, &b, v, path, out)?;
        }
        if let Some(Value::Array(all_of)) = n.get("allOf") {
            for s in all_of {
                self.walk(s, &b, v, path, out)?;
            }
        }
        if let Some(Value::Array(any_of)) = n.get("anyOf") {
            self.walk_union(any_of, &b, v, path, out, false)?;
        }
        if let Some(Value::Array(one_of)) = n.get("oneOf") {
            self.walk_union(one_of, &b, v, path, out, true)?;
        }
        if let Some(not) = n.get("not")
            && self.ok(not, &b, v)?
        {
            push(out, "not", "must not match the schema in not".into(), path);
        }
        if let Some(r#if) = n.get("if") {
            let branch = if self.ok(r#if, &b, v)? {
                n.get("then")
            } else {
                n.get("else")
            };
            if let Some(branch) = branch {
                self.walk(branch, &b, v, path, out)?;
            }
        }
        if let Some(Value::String(r)) = n.get("$ref") {
            self.walk_ref(r, &b, v, path, out)?;
        }
        if out.len() == start
            && (n.contains_key("unevaluatedProperties") || n.contains_key("unevaluatedItems"))
        {
            self.walk_unevaluated(node, n, &b, v, path, out)?;
        }
        if out.len() == start && matches!(n.get("$dynamicRef"), Some(Value::String(_))) {
            push(
                out,
                "$dynamicRef",
                "does not match the dynamically referenced schema".into(),
                path,
            );
        }
        Ok(())
    }

    // A step through a reference counts towards `MAX_DEPTH`: a cycle that consumes nothing walks without end.
    fn walk_ref(
        &mut self,
        r#ref: &str,
        base: &str,
        v: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        deeper(|| Ok(()), || self.walk_ref_step(r#ref, base, v, path, out))
    }

    fn walk_ref_step(
        &mut self,
        r#ref: &str,
        base: &str,
        v: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        let target = self.c.r.resolve(r#ref, base)?;
        if *target.node == Value::Bool(false) && self.c.r.is_unresolved(r#ref, base) {
            push(out, "$ref", format!("unresolved reference {}", r#ref), path);
            return Ok(());
        }
        if !is_schema_object(target.node) || !(v.is_object() || v.is_array()) {
            return self.walk(target.node, &target.base, v, path, out);
        }
        let key = (
            std::ptr::from_ref(target.node) as usize,
            std::ptr::from_ref(v) as usize,
        );
        let memo = self.memo.get_or_insert_with(HashMap::new);
        if let Some(known) = memo.get(&key)
            && known.path == path
        {
            out.extend(known.errors.iter().cloned());
            return Ok(());
        }
        let mut errors = Vec::new();
        self.walk(target.node, &target.base, v, path, &mut errors)?;
        out.extend(errors.iter().cloned());
        self.memo.get_or_insert_with(HashMap::new).insert(
            key,
            Known {
                path: path.to_string(),
                errors,
            },
        );
        Ok(())
    }

    fn walk_string(
        &mut self,
        node: &'a SchemaObject,
        v: &str,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        let n = code_points(v) as f64;
        if let Some(min_length) = number(node.get("minLength"))
            && n < min_length
        {
            push(
                out,
                "minLength",
                format!(
                    "expected at least {} characters",
                    number_to_string(min_length)
                ),
                path,
            );
        }
        if let Some(max_length) = number(node.get("maxLength"))
            && n > max_length
        {
            push(
                out,
                "maxLength",
                format!(
                    "expected at most {} characters",
                    number_to_string(max_length)
                ),
                path,
            );
        }
        if let Some(Value::String(pattern)) = node.get("pattern")
            && !shared_regex(pattern)?.test(v)
        {
            push(out, "pattern", format!("expected to match {pattern}"), path);
        }
        let formats = self.c.formats;
        let format = match (formats, node.get("format")) {
            (Some(formats), Some(Value::String(name))) => {
                formats.get(name).map(|format| (name, format))
            }
            _ => None,
        };
        if let Some((name, format)) = format
            && !format(v)
        {
            push(out, "format", format!("expected format {name}"), path);
        }
        Ok(())
    }

    /// Upstream's walkBytes, for a Uint8Array value against `type: "bytes"`. No Value is a Uint8Array, so walk never
    /// calls it; `len` is the byte length.
    #[allow(dead_code)]
    fn walk_bytes(
        &self,
        node: &SchemaObject,
        len: usize,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) {
        let len = len as f64;
        if let Some(min_length) = number(node.get("minLength"))
            && len < min_length
        {
            push(
                out,
                "minLength",
                format!("expected at least {} bytes", number_to_string(min_length)),
                path,
            );
        }
        if let Some(max_length) = number(node.get("maxLength"))
            && len > max_length
        {
            push(
                out,
                "maxLength",
                format!("expected at most {} bytes", number_to_string(max_length)),
                path,
            );
        }
    }

    // Numbers and bigints alike: bounds of either kind compare with values of either kind.
    // (Rust: no bigints, so both are f64.)
    fn walk_number(&self, node: &SchemaObject, v: f64, path: &str, out: &mut Vec<ValidationError>) {
        let minimum = is_bound(node.get("minimum"));
        let maximum = is_bound(node.get("maximum"));
        let exclusive_minimum = is_bound(node.get("exclusiveMinimum"));
        let exclusive_maximum = is_bound(node.get("exclusiveMaximum"));
        let multiple_of = is_bound(node.get("multipleOf"));
        if let Some(minimum) = minimum
            && v < minimum
        {
            push(
                out,
                "minimum",
                format!("expected >= {}", number_to_string(minimum)),
                path,
            );
        }
        if let Some(maximum) = maximum
            && v > maximum
        {
            push(
                out,
                "maximum",
                format!("expected <= {}", number_to_string(maximum)),
                path,
            );
        }
        if let Some(exclusive_minimum) = exclusive_minimum
            && v <= exclusive_minimum
        {
            push(
                out,
                "exclusiveMinimum",
                format!("expected > {}", number_to_string(exclusive_minimum)),
                path,
            );
        }
        if let Some(exclusive_maximum) = exclusive_maximum
            && v >= exclusive_maximum
        {
            push(
                out,
                "exclusiveMaximum",
                format!("expected < {}", number_to_string(exclusive_maximum)),
                path,
            );
        }
        if let Some(multiple_of) = multiple_of
            && !is_multiple(v, multiple_of)
        {
            push(
                out,
                "multipleOf",
                format!("expected a multiple of {}", number_to_string(multiple_of)),
                path,
            );
        }
    }

    fn walk_object(
        &mut self,
        node: &'a SchemaObject,
        b: &str,
        value: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        let Some(v) = value.as_object() else {
            return Ok(());
        };
        let properties = node.get("properties").and_then(Value::as_object);
        let has_property = |k: &str| properties.is_some_and(|p| p.contains_key(k));
        let required = match node.get("required") {
            Some(Value::Array(required)) => required.as_slice(),
            _ => &[],
        };
        for k in required {
            let Some(k) = k.as_str() else { continue };
            // Present and set to undefined: missing unless its schema takes undefined (see declaredObject).
            // (Rust: no property is set to undefined, so only an absent one is missing.)
            if !v.contains_key(k) {
                push(out, "required", "missing".into(), &pointer(path, k));
            }
        }
        if let Some(properties) = properties {
            for (k, s) in js_entries(properties) {
                if let Some(x) = v.get(k) {
                    self.walk(s, b, x, &pointer(path, k), out)?;
                }
            }
        }
        let patterns: Vec<(&'a String, &'a Value)> = match node.get("patternProperties") {
            Some(Value::Object(patterns)) => js_entries(patterns).collect(),
            _ => Vec::new(),
        };
        for (k, x) in js_entries(v) {
            let mut matched = has_property(k);
            for (p, s) in &patterns {
                if shared_regex(p)?.test(k) {
                    matched = true;
                    self.walk(s, b, x, &pointer(path, k), out)?;
                }
            }
            if !matched && let Some(additional) = node.get("additionalProperties") {
                if *additional == Value::Bool(false) {
                    push(
                        out,
                        "additionalProperties",
                        "unknown field".into(),
                        &pointer(path, k),
                    );
                } else {
                    self.walk(additional, b, x, &pointer(path, k), out)?;
                }
            }
            if let Some(names) = node.get("propertyNames")
                && !self.ok(names, b, &Value::String(k.clone()))?
            {
                push(
                    out,
                    "propertyNames",
                    "invalid property name".into(),
                    &pointer(path, k),
                );
            }
        }
        let count = v.len() as f64;
        if let Some(min_properties) = number(node.get("minProperties"))
            && count < min_properties
        {
            push(
                out,
                "minProperties",
                format!(
                    "expected at least {} properties",
                    number_to_string(min_properties)
                ),
                path,
            );
        }
        if let Some(max_properties) = number(node.get("maxProperties"))
            && count > max_properties
        {
            push(
                out,
                "maxProperties",
                format!(
                    "expected at most {} properties",
                    number_to_string(max_properties)
                ),
                path,
            );
        }
        // `{ ...dependentRequired, ...dependencies }`: a later key replaces the value in place.
        let mut dependencies: Vec<(&'a String, &'a Value)> = Vec::new();
        let dependent_required = match node.get("dependentRequired") {
            Some(Value::Object(d)) if self.c.draft != Draft::Draft7 => Some(d),
            _ => None,
        };
        let draft7_dependencies = node.get("dependencies").and_then(Value::as_object);
        for (k, d) in dependent_required
            .into_iter()
            .chain(draft7_dependencies)
            .flatten()
        {
            match dependencies.iter_mut().find(|(key, _)| *key == k) {
                Some(entry) => entry.1 = d,
                None => dependencies.push((k, d)),
            }
        }
        // `{ ...dependentRequired, ...dependencies }` enumerates in JavaScript's key order.
        js_order(&mut dependencies);
        for (k, d) in dependencies {
            if !v.contains_key(k) {
                continue;
            }
            match d {
                Value::Array(d) => {
                    for r in d {
                        let r = js_string(r);
                        if !v.contains_key(&r) {
                            push(
                                out,
                                "dependentRequired",
                                format!("required when {k} is present"),
                                &pointer(path, &r),
                            );
                        }
                    }
                }
                d => self.walk(d, b, value, path, out)?,
            }
        }
        if self.c.draft != Draft::Draft7
            && let Some(Value::Object(dependent_schemas)) = node.get("dependentSchemas")
        {
            for (k, s) in js_entries(dependent_schemas) {
                if v.contains_key(k) {
                    self.walk(s, b, value, path, out)?;
                }
            }
        }
        Ok(())
    }

    fn walk_array(
        &mut self,
        node: &'a SchemaObject,
        b: &str,
        value: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        let Some(v) = value.as_array() else {
            return Ok(());
        };
        let mut prefix: &'a [Value] = &[];
        let rest: Option<&'a Value>;
        if let Some(Value::Array(items)) = node.get("items") {
            prefix = items;
            rest = node.get("additionalItems");
        } else {
            if self.c.draft != Draft::Draft7
                && let Some(Value::Array(prefix_items)) = node.get("prefixItems")
            {
                prefix = prefix_items;
            }
            rest = node.get("items");
        }
        for (i, x) in v.iter().enumerate() {
            let s = if i < prefix.len() {
                Some(&prefix[i])
            } else {
                rest
            };
            if let Some(s) = s {
                self.walk(s, b, x, &format!("{path}/{i}"), out)?;
            }
        }
        let len = v.len() as f64;
        if let Some(min_items) = number(node.get("minItems"))
            && len < min_items
        {
            push(
                out,
                "minItems",
                format!("expected at least {} items", number_to_string(min_items)),
                path,
            );
        }
        if let Some(max_items) = number(node.get("maxItems"))
            && len > max_items
        {
            push(
                out,
                "maxItems",
                format!("expected at most {} items", number_to_string(max_items)),
                path,
            );
        }
        if node.get("uniqueItems") == Some(&Value::Bool(true)) && !unique_check(value) {
            push(out, "uniqueItems", "expected unique items".into(), path);
        }
        if let Some(contains) = node.get("contains") {
            let draft7 = self.c.draft == Draft::Draft7;
            let min = if draft7 {
                None
            } else {
                number(node.get("minContains"))
            }
            .unwrap_or(1.0);
            let max = if draft7 {
                None
            } else {
                number(node.get("maxContains"))
            }
            .unwrap_or(f64::INFINITY);
            if !contains_check(self.c.check(contains, b)?, min, max)(value) {
                push(out, "contains", contains_message(min, max), path);
            }
        }
        Ok(())
    }

    fn walk_union(
        &mut self,
        branches: &'a [Value],
        b: &str,
        v: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
        exactly_one: bool,
    ) -> Result<(), CompileError> {
        let mut matches = 0;
        for s in branches {
            if self.ok(s, b, v)? {
                matches += 1;
            }
        }
        if matches == 1 || (!exactly_one && matches > 0) {
            return Ok(());
        }
        let keyword = if exactly_one { "oneOf" } else { "anyOf" };
        if matches > 1 {
            push(
                out,
                keyword,
                "matches more than one alternative".into(),
                path,
            );
            return Ok(());
        }
        // A tagged union reports the branch its tag selects; otherwise the branch whose first error is deepest.
        let tag = self.tag_of(branches, b)?;
        if let Some(tag) = tag
            && let Some(object) = v.as_object().filter(|_| is_object(v))
        {
            let i = object
                .get(tag.key)
                .and_then(|x| tag.values.iter().position(|t| strict_equal(t, x)));
            match i {
                None => {
                    let values: Vec<Value> = tag.values.iter().map(|&t| t.clone()).collect();
                    push(
                        out,
                        keyword,
                        format!("expected one of {}", list_values(&values)),
                        &pointer(path, tag.key),
                    );
                }
                Some(i) => self.walk(&branches[i], b, v, path, out)?,
            }
            return Ok(());
        }
        // An object is blamed on the branch that declares most of its properties (the one it was most likely meant for),
        // then on the branch whose first error is deepest.
        let mut best: Option<(Vec<ValidationError>, usize)> = None;
        for s in branches {
            let mut errors = Vec::new();
            self.walk(s, b, v, path, &mut errors)?;
            if errors.is_empty() {
                continue;
            }
            let declared = if is_object(v) {
                self.declared_keys(s, b, v)?
            } else {
                0
            };
            let better = match &best {
                None => true,
                Some((best_errors, best_declared)) => {
                    declared > *best_declared
                        || (declared == *best_declared
                            && utf16_len(&errors[0].path) > utf16_len(&best_errors[0].path))
                }
            };
            if better {
                best = Some((errors, declared));
            }
        }
        match best {
            Some((errors, _)) => out.extend(errors),
            None => push(out, keyword, "matches no alternative".into(), path),
        }
        Ok(())
    }

    /// How many of the keys of `v` the branch `s` (through a `$ref`) declares in `properties`.
    fn declared_keys(&mut self, s: &'a Value, b: &str, v: &Value) -> Result<usize, CompileError> {
        let node = self.through_ref(s, b)?;
        let properties = node
            .as_object()
            .and_then(|n| n.get("properties"))
            .and_then(Value::as_object);
        let Some(v) = v.as_object() else { return Ok(0) };
        Ok(v.keys()
            .filter(|k| properties.is_some_and(|p| p.contains_key(*k)))
            .count())
    }

    /// Rust-only: `s`, or the target of its `$ref`, as declaredKeys and tagOf both compute it.
    fn through_ref(&mut self, s: &'a Value, b: &str) -> Result<&'a Value, CompileError> {
        match s.as_object().and_then(|n| n.get("$ref")) {
            Some(Value::String(r)) => {
                let base = self.c.r.base_for(s, b);
                Ok(self.c.r.resolve(r, &base)?.node)
            }
            _ => Ok(s),
        }
    }

    fn tag_of(&mut self, branches: &'a [Value], b: &str) -> Result<Option<Tag<'a>>, CompileError> {
        let mut resolved = Vec::with_capacity(branches.len());
        for s in branches {
            resolved.push(self.through_ref(s, b)?);
        }
        let properties_of = |s: &'a Value| {
            s.as_object()
                .and_then(|n| n.get("properties"))
                .and_then(Value::as_object)
        };
        let Some(first) = resolved.first().and_then(|&first| properties_of(first)) else {
            return Ok(None);
        };
        for key in js_keys(first) {
            let values: Vec<Option<&'a Value>> = resolved
                .iter()
                .map(|&s| {
                    let tag = properties_of(s).and_then(|p| p.get(key));
                    tag.and_then(Value::as_object).and_then(|t| t.get("const"))
                })
                .collect();
            let primitive = values
                .iter()
                .all(|x| matches!(x, Some(x) if !x.is_object() && !x.is_array()));
            if !primitive {
                continue;
            }
            let values: Vec<&'a Value> = values.into_iter().flatten().collect();
            // `new Set(values).size === values.length`: no two values are the same.
            let distinct = values
                .iter()
                .enumerate()
                .all(|(i, x)| !values[..i].iter().any(|y| strict_equal(x, y)));
            if distinct {
                return Ok(Some(Tag { key, values }));
            }
        }
        Ok(None)
    }

    fn walk_unevaluated(
        &mut self,
        node: &'a Value,
        n: &'a SchemaObject,
        b: &str,
        v: &Value,
        path: &str,
        out: &mut Vec<ValidationError>,
    ) -> Result<(), CompileError> {
        // `b` already applies the node's `$id`; the copy must not apply it again.
        let unevaluated_properties = n.get("unevaluatedProperties");
        let unevaluated_items = n.get("unevaluatedItems");
        let mut a = new_annotations();
        let check = self.c.annotating_without(
            node,
            &["unevaluatedProperties", "unevaluatedItems", "$id"],
            b,
        )?;
        check(v, &mut a);
        if let (Some(object), Some(unevaluated_properties)) =
            (v.as_object(), unevaluated_properties)
            && is_object(v)
            && !a.all_props
        {
            for (k, x) in js_entries(object) {
                if a.props.as_ref().is_some_and(|props| props.contains(k)) {
                    continue;
                }
                if *unevaluated_properties == Value::Bool(false) {
                    push(
                        out,
                        "unevaluatedProperties",
                        "unknown field".into(),
                        &pointer(path, k),
                    );
                } else {
                    self.walk(unevaluated_properties, b, x, &pointer(path, k), out)?;
                }
            }
        }
        if let (Value::Array(items), Some(unevaluated_items)) = (v, unevaluated_items)
            && !a.all_items
        {
            for (i, x) in items.iter().enumerate().skip(a.items) {
                if a.indexes
                    .as_ref()
                    .is_some_and(|indexes| indexes.contains(&i))
                {
                    continue;
                }
                if *unevaluated_items == Value::Bool(false) {
                    push(
                        out,
                        "unevaluatedItems",
                        "unexpected item".into(),
                        &format!("{path}/{i}"),
                    );
                } else {
                    self.walk(unevaluated_items, b, x, &format!("{path}/{i}"), out)?;
                }
            }
        }
        Ok(())
    }
}

/// The tag of a tagged union: the property whose `const` differs in every branch, and those consts in branch order.
struct Tag<'a> {
    key: &'a str,
    values: Vec<&'a Value>,
}

/// Upstream's `push` closure: an error at `at` (the walked value's path unless a child's).
fn push(out: &mut Vec<ValidationError>, keyword: &str, message: String, at: &str) {
    out.push(ValidationError {
        path: at.to_string(),
        keyword: keyword.to_string(),
        message,
    });
}

// Enum errors name the allowed values; a long list (an enum of thousands) is cut, so the message stays readable.
const LISTED_VALUES: usize = 20;

/// `values` as JSON, at most LISTED_VALUES of them, then how many more there are.
fn list_values(values: &[Value]) -> String {
    if values.len() <= LISTED_VALUES {
        return stringify(&Value::Array(values.to_vec()));
    }
    let listed = stringify(&Value::Array(values[..LISTED_VALUES].to_vec()));
    // `listed.slice(0, -1)` drops the closing bracket.
    format!(
        "{}, ... and {} more]",
        &listed[..listed.len() - 1],
        values.len() - LISTED_VALUES
    )
}

fn contains_message(min: f64, max: f64) -> String {
    if max == f64::INFINITY {
        return format!(
            "expected at least {} matching {}",
            number_to_string(min),
            if min == 1.0 { "item" } else { "items" }
        );
    }
    if min == 0.0 {
        return format!(
            "expected at most {} matching {}",
            number_to_string(max),
            if max == 1.0 { "item" } else { "items" }
        );
    }
    format!(
        "expected between {} and {} matching items",
        number_to_string(min),
        number_to_string(max)
    )
}

/// The bound a keyword gives, when it is a number (upstream also takes a bigint, which no Value is).
fn is_bound(value: Option<&Value>) -> Option<f64> {
    number(value)
}

fn pointer(path: &str, key: &str) -> String {
    format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"))
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Array(_) => "array",
        // Upstream's "bytes", "bigint" and the non-finite numbers ("NaN", "Infinity") are values no Value is.
        Value::Number(x) if x.as_f64().is_some_and(|x| x.fract() == 0.0) => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Bool(_) => "boolean",
        Value::Object(_) => "object",
    }
}

/// Rust-only: `typeof value === "number"` for a keyword's value, as the number.
fn number(value: Option<&Value>) -> Option<f64> {
    value.and_then(Value::as_f64)
}

/// Rust-only: `values.join(sep)` as JavaScript gives it: a null element is empty.
fn js_join(values: &[Value], sep: &str) -> String {
    values
        .iter()
        .map(|v| {
            if v.is_null() {
                String::new()
            } else {
                js_string(v)
            }
        })
        .collect::<Vec<_>>()
        .join(sep)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn pointer_escapes_tilde_and_slash() {
        assert_eq!(pointer("", "a"), "/a");
        assert_eq!(pointer("/x", "a/b~c"), "/x/a~1b~0c");
    }

    #[test]
    fn list_values_cuts_after_twenty() {
        assert_eq!(list_values(&[json!("a"), json!(1)]), r#"["a",1]"#);
        let values: Vec<Value> = (0..23).map(|i| json!(i)).collect();
        assert_eq!(
            list_values(&values),
            "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19, ... and 3 more]"
        );
        let twenty: Vec<Value> = (0..20).map(|i| json!(i)).collect();
        assert_eq!(
            list_values(&twenty),
            "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19]"
        );
    }

    #[test]
    fn contains_message_names_the_bounds() {
        assert_eq!(
            contains_message(1.0, f64::INFINITY),
            "expected at least 1 matching item"
        );
        assert_eq!(
            contains_message(2.0, f64::INFINITY),
            "expected at least 2 matching items"
        );
        assert_eq!(
            contains_message(0.0, 1.0),
            "expected at most 1 matching item"
        );
        assert_eq!(
            contains_message(0.0, 3.0),
            "expected at most 3 matching items"
        );
        assert_eq!(
            contains_message(2.0, 3.0),
            "expected between 2 and 3 matching items"
        );
    }

    #[test]
    fn type_name_tells_integers_from_numbers() {
        assert_eq!(type_name(&json!(null)), "null");
        assert_eq!(type_name(&json!([])), "array");
        assert_eq!(type_name(&json!(3)), "integer");
        assert_eq!(type_name(&json!(3.0)), "integer");
        assert_eq!(type_name(&json!(3.5)), "number");
        assert_eq!(type_name(&json!("s")), "string");
        assert_eq!(type_name(&json!(true)), "boolean");
        assert_eq!(type_name(&json!({})), "object");
    }

    #[test]
    fn js_join_follows_javascript() {
        assert_eq!(
            js_join(&[json!("string"), json!("null")], " or "),
            "string or null"
        );
        assert_eq!(
            js_join(&[json!(1), json!(null), json!(true), json!([1, 2])], " or "),
            "1 or  or true or 1,2"
        );
    }
}
