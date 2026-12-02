//! Port of packages/schema/src/compiler.ts at upstream 0b251093e.
//!
//! The compiler: a schema to one check closure, built once. Keywords group by the type they constrain, so a value
//! is classified once per schema, and the common shapes (closed objects, arrays of one item schema, tagged unions,
//! leaf schemas) get one specialized closure each.
//!
//! Deviations:
//! - Caches are keyed by the address of the borrowed schema node, where upstream keys them by object identity.
//!   Upstream compiles a copy of a schema object without some keywords (`buildAnnotating`'s `rest`); Rust reads the
//!   same node through a `View` that hides those keywords, since a copy would have no stable address.
//! - A recursive reference goes through a `Weak` slot (`checks::indirect`). When the compile made one, the root check
//!   also holds every cached check, so a slot's target lives as long as the root and no cycle of `Arc`s forms.
//! - `$dynamicRef` targets are compiled once the root check is built, for every `$dynamicAnchor` of the name, until
//!   compiling them loads no document with more anchors; a lookup the explainer or the coercer adds later is filled
//!   when its outermost compile returns. Upstream compiles each on first use while a value is checked. The checks are the same; a schema whose anchors fail to compile fails at compile() instead of at
//!   check time.
//! - `RESTART` is `CompileError::Restart`.
//! - A node whose build fails keeps its indirection in the cache, as upstream's does, and a later check built on it
//!   compiles. Upstream's indirection then throws when called; Rust's records the call instead
//!   (`checks::catch_empty_slots`), and the coercer, the only caller that compiles after a failed build, treats
//!   the check as upstream's catch does.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock, Weak};

use serde_json::Value;

use crate::annotations::{
    ANNOTATING_FALSE, ANNOTATING_TRUE, AnnotatingCheck, AnnotatingSlot, DynamicScope, annotate_all,
    annotate_any, annotate_array, annotate_dependent, annotate_if, annotate_object,
    ignore_annotations, indirect_annotating, isolate_annotations, scoped_annotating,
    unevaluated_items, unevaluated_properties, with_fresh_annotations,
};
use crate::checks::{
    ALWAYS, Bound, Entry, Guard, IS_ARRAY, IS_OBJECT, NEVER, Slot, TYPE_CHECKS, UNIQUE_CHECK, and,
    any_check, bytes_check, const_check, contains_check, dependent_required_check,
    dependent_schemas_check, enum_check, guard_array, guard_object, if_check, indirect,
    items_check, length_check, list_check, masked_any_check, not_check, number_check, one_check,
    open_object, property_count_check, property_names_check, scoped_check, strict_equal,
    string_check, tagged_check, type_check, type_mask,
};
use crate::checks::{declared_object, deeper, grow};
use crate::resolver::{Resolved, Resolver, document_of, node_key, resolve_uri};
use crate::shared::{js_entries, js_keys, shared_regex};
use crate::types::{
    Check, CompileError, CompileOptions, Draft, FormatCheck, JsonSchema, SchemaObject,
};

/// A schema object read without some of its keywords: upstream's copy of an object without them.
#[derive(Clone, Copy)]
struct View<'a, 's> {
    o: &'a SchemaObject,
    /// Hide the keywords an annotating check handles itself (`ANNOTATING`).
    skip_annotating: bool,
    skip: &'s [&'s str],
}

impl<'a, 's> View<'a, 's> {
    fn whole(o: &'a SchemaObject) -> Self {
        View {
            o,
            skip_annotating: false,
            skip: &[],
        }
    }

    fn hidden(&self, k: &str) -> bool {
        self.skip.contains(&k) || (self.skip_annotating && ANNOTATING.contains(&k))
    }

    fn get(&self, k: &str) -> Option<&'a Value> {
        if self.hidden(k) { None } else { self.o.get(k) }
    }

    fn keys(&self) -> impl Iterator<Item = &'a String> + '_ {
        self.o.keys().filter(|k| !self.hidden(k))
    }

    fn str(&self, k: &str) -> Option<&'a str> {
        self.get(k).and_then(Value::as_str)
    }

    fn array(&self, k: &str) -> Option<&'a Vec<Value>> {
        self.get(k).and_then(Value::as_array)
    }

    fn object(&self, k: &str) -> Option<&'a SchemaObject> {
        self.get(k).and_then(Value::as_object)
    }
}

/// A `$dynamicRef` lookup filled once the root check is built: the check of the anchor of `name` per resource URI.
struct PendingLookup<C: ?Sized> {
    name: String,
    found: Arc<OnceLock<Found<C>>>,
}

/// The check of the anchor of a lookup's name, per resource URI.
type Found<C> = HashMap<String, Weak<C>>;

type DynCheck = dyn Fn(&Value) -> bool + Send + Sync;
type DynAnnotating = dyn Fn(&Value, &mut crate::annotations::Annotations) -> bool + Send + Sync;

/// One compile of a schema. Its caches and indexes are garbage once the root check is built.
pub struct Compiler<'a> {
    pub r: Resolver<'a>,
    pub draft: Draft,
    pub formats: Option<&'a HashMap<String, FormatCheck>>,
    /// Whether checks track the dynamic scope (the schema has a bookended `$dynamicRef`).
    pub dynamic: bool,
    schema: &'a JsonSchema,
    scope: DynamicScope,
    cache: HashMap<*const Value, Check>,
    annotating_cache: HashMap<*const Value, AnnotatingCheck>,
    /// The nodes whose checks are being built, whose cache entries are still their indirections.
    building: HashSet<*const Value>,
    building_annotating: HashSet<*const Value>,
    /// Whether a recursive reference went through a slot (or a `$dynamicRef` lookup holds checks weakly), so the
    /// root check must keep the cached checks alive.
    indirected: bool,
    pending: Vec<PendingLookup<DynCheck>>,
    pending_annotating: Vec<PendingLookup<DynAnnotating>>,
    /// Whether fill_lookups is running, so the checks it compiles don't start it again.
    filling: bool,
    root_check: Option<Check>,
}

impl<'a> Compiler<'a> {
    pub fn new(schema: &'a JsonSchema, options: &'a CompileOptions, dynamic: bool) -> Self {
        let r = Resolver::new(schema, options);
        Compiler {
            draft: r.draft,
            r,
            formats: options.formats.as_ref(),
            dynamic,
            schema,
            scope: DynamicScope::new(),
            cache: HashMap::new(),
            annotating_cache: HashMap::new(),
            building: HashSet::new(),
            building_annotating: HashSet::new(),
            indirected: false,
            pending: Vec::new(),
            pending_annotating: Vec::new(),
            filling: false,
            root_check: None,
        }
    }

    /// The check of the root schema.
    pub fn root(&mut self) -> Result<Check, CompileError> {
        if let Some(root) = &self.root_check {
            return Ok(root.clone());
        }
        let base = self.r.root_base.clone();
        let check = self.check(self.schema, &base)?;
        self.fill_lookups()?;
        let root = if self.indirected {
            let keep: Vec<Check> = self.cache.values().cloned().collect();
            let keep_annotating: Vec<AnnotatingCheck> =
                self.annotating_cache.values().cloned().collect();
            let inner = check.clone();
            Arc::new(move |v: &Value| {
                let _ = (&keep, &keep_annotating);
                inner(v)
            }) as Check
        } else {
            check
        };
        self.root_check = Some(root.clone());
        Ok(root)
    }

    // Compiles the targets of the `$dynamicRef` lookups. A target's own `$dynamicRef`s add lookups, and a target that
    // references a registered document adds that document's `$dynamicAnchor`s, so it compiles until neither grows;
    // upstream reads the anchors when a value is checked and sees every document loaded by then.
    fn fill_lookups(&mut self) -> Result<(), CompileError> {
        self.filling = true;
        let filled = self.fill_lookups_now();
        self.filling = false;
        filled
    }

    // After root(), the explainer and the coercer compile subschemas the root check did not reach, and a
    // `$dynamicRef` among them adds a lookup. It is filled once the outermost compile returns: before that a target
    // may still be building, and a lookup would hold its indirection weakly, which is dropped when the build ends.
    fn fill_late_lookups(&mut self) -> Result<(), CompileError> {
        let pending = !self.pending.is_empty() || !self.pending_annotating.is_empty();
        let outermost = self.building.is_empty() && self.building_annotating.is_empty();
        if pending && outermost && !self.filling && self.root_check.is_some() {
            self.fill_lookups()?;
        }
        Ok(())
    }

    fn fill_lookups_now(&mut self) -> Result<(), CompileError> {
        // The lookups hold their checks weakly, so the root must keep the cached checks.
        self.indirected |= !self.pending.is_empty() || !self.pending_annotating.is_empty();
        let mut lookups: Vec<(PendingLookup<DynCheck>, Found<DynCheck>)> = Vec::new();
        let mut annotating: Vec<(PendingLookup<DynAnnotating>, Found<DynAnnotating>)> = Vec::new();
        loop {
            let anchors = self.r.dynamic_anchors.len();
            let added = !self.pending.is_empty() || !self.pending_annotating.is_empty();
            lookups.extend(
                std::mem::take(&mut self.pending)
                    .into_iter()
                    .map(|l| (l, HashMap::new())),
            );
            annotating.extend(
                std::mem::take(&mut self.pending_annotating)
                    .into_iter()
                    .map(|l| (l, HashMap::new())),
            );
            for (lookup, found) in &mut lookups {
                for (uri, target, base) in self.anchors_named(&lookup.name) {
                    if let std::collections::hash_map::Entry::Vacant(entry) = found.entry(uri) {
                        entry.insert(Arc::downgrade(&self.check(target, &base)?));
                    }
                }
            }
            for (lookup, found) in &mut annotating {
                for (uri, target, base) in self.anchors_named(&lookup.name) {
                    if let std::collections::hash_map::Entry::Vacant(entry) = found.entry(uri) {
                        entry.insert(Arc::downgrade(&self.annotating(target, &base)?));
                    }
                }
            }
            if !added && self.r.dynamic_anchors.len() == anchors {
                break;
            }
        }
        for (lookup, found) in lookups {
            let _ = lookup.found.set(found);
        }
        for (lookup, found) in annotating {
            let _ = lookup.found.set(found);
        }
        Ok(())
    }

    // Every `$dynamicAnchor` of `name`: the URI of its resource, its schema and the base it compiles under.
    fn anchors_named(&self, name: &str) -> Vec<(String, &'a Value, String)> {
        let suffix = format!("#{name}");
        self.r
            .dynamic_anchors
            .iter()
            .filter_map(|(key, target)| {
                let uri = key.strip_suffix(&suffix)?.to_string();
                let base = self
                    .r
                    .base_of
                    .get(&node_key(target))
                    .cloned()
                    .unwrap_or_else(|| uri.clone());
                Some((uri, *target, base))
            })
            .collect()
    }

    /// The check of a schema (cached by schema object; a recursive reference goes through an indirection).
    pub fn check(&mut self, node: &'a Value, base: &str) -> Result<Check, CompileError> {
        let o = match node {
            Value::Bool(true) => return Ok(ALWAYS.clone()),
            Value::Bool(false) => return Ok(NEVER.clone()),
            Value::Object(o) => o,
            _ => return Err(not_a_schema(node)),
        };
        let key = node_key(node);
        if let Some(cached) = self.cache.get(&key) {
            // The entry of a node still being built is its indirection: this is a recursive reference.
            self.indirected |= self.building.contains(&key);
            return Ok(cached.clone());
        }
        if let Some(bare) = self.bare_type(o) {
            return Ok(bare);
        }
        let slot: Slot = Arc::new(OnceLock::new());
        self.cache.insert(key, indirect(slot.clone()));
        self.building.insert(key);
        let b = self.r.base_for(node, base);
        // A deeply nested schema compiles on a stack with room for it.
        let check = grow(|| self.build(node, o, &b));
        self.building.remove(&key);
        let check = check?;
        let _ = slot.set(Arc::downgrade(&check));
        self.cache.insert(key, check.clone());
        self.fill_late_lookups()?;
        Ok(check)
    }

    fn build(
        &mut self,
        node: &'a Value,
        o: &'a SchemaObject,
        base: &str,
    ) -> Result<Check, CompileError> {
        if self.draft == Draft::Draft7
            && let Some(r) = o.get("$ref").and_then(Value::as_str)
        {
            return self.ref_(r, base);
        }
        if self.draft != Draft::Draft7
            && (o.contains_key("unevaluatedProperties") || o.contains_key("unevaluatedItems"))
        {
            return Ok(with_fresh_annotations(self.annotating(node, base)?));
        }
        let check = self.plain(View::whole(o), base)?;
        Ok(if self.dynamic && self.r.is_resource(node, base) {
            scoped_check(self.scope.clone(), base.to_string(), check)
        } else {
            check
        })
    }

    /// The module-level check of a schema that is only a `type` (with annotations), `ALWAYS` for one with no
    /// assertion at all; None for every other schema. These are the most common subschemas and cost nothing to
    /// share.
    fn bare_type(&self, node: &SchemaObject) -> Option<Check> {
        let mut r#type = None;
        for (k, v) in node {
            if k == "type" {
                r#type = Some(v);
            } else if !NEUTRAL_KEYWORDS.contains(&k.as_str()) {
                return None;
            }
        }
        match r#type {
            None => Some(ALWAYS.clone()),
            Some(Value::String(t)) => TYPE_CHECKS.get(t.as_str()).cloned(),
            Some(_) => None,
        }
    }

    /// Every keyword of `node`, not tracking annotations.
    fn plain(&mut self, node: View<'a, '_>, base: &str) -> Result<Check, CompileError> {
        let mut parts: Vec<Check> = Vec::new();
        let types: Option<Vec<Value>> = node.get("type").map(|t| match t {
            Value::Array(list) => list.clone(),
            other => vec![other.clone()],
        });
        let single = types
            .as_ref()
            .filter(|t| t.len() == 1)
            .and_then(|t| t[0].as_str().map(str::to_string));
        let single = single.as_deref();
        let type_in_group = if single == Some("bytes") {
            parts.push(bytes_check(
                number(node.get("minLength")).unwrap_or(0.0),
                number(node.get("maxLength")).unwrap_or(f64::INFINITY),
            ));
            true
        } else {
            let string = self.string_group(node, single == Some("string"))?;
            if let Some(string) = &string {
                parts.push(string.clone());
            }
            let numeric = matches!(single, Some("number" | "integer" | "bigint"));
            let mode = match single {
                Some("number") => 1,
                Some("integer") => 2,
                Some("bigint") => 3,
                _ => 0,
            };
            let number = self.number_group(node, mode);
            if let Some(number) = &number {
                parts.push(number.clone());
            }
            let object = self.object_group(node, base, single == Some("object"))?;
            if let Some(object) = &object {
                parts.push(object.clone());
            }
            let array = self.array_group(node, base, single == Some("array"))?;
            if let Some(array) = &array {
                parts.push(array.clone());
            }
            (single == Some("string") && string.is_some())
                || (numeric && number.is_some())
                || (single == Some("object") && object.is_some())
                || (single == Some("array") && array.is_some())
        };
        if let Some(types) = &types
            && !type_in_group
        {
            parts.insert(0, type_check(types));
        }
        self.in_place(node, base, &mut parts)?;
        Ok(and(parts))
    }

    // The keywords that apply to the value itself, whatever its type.
    fn in_place(
        &mut self,
        node: View<'a, '_>,
        base: &str,
        parts: &mut Vec<Check>,
    ) -> Result<(), CompileError> {
        if let Some(values) = node.array("enum") {
            parts.push(enum_check(values));
        }
        if let Some(value) = node.get("const") {
            parts.push(const_check(value));
        }
        if let Some(all) = node.array("allOf") {
            let checks = all
                .iter()
                .map(|s| self.check(s, base))
                .collect::<Result<Vec<_>, _>>()?;
            parts.push(and(checks));
        }
        if let Some(any) = node.array("anyOf") {
            parts.push(self.union(any, base, false)?);
        }
        if let Some(one) = node.array("oneOf") {
            parts.push(self.union(one, base, true)?);
        }
        if let Some(not) = node.get("not") {
            parts.push(not_check(self.check(not, base)?));
        }
        if let Some(cond) = node.get("if")
            && (node.get("then").is_some() || node.get("else").is_some())
        {
            let then = match node.get("then") {
                None => ALWAYS.clone(),
                Some(s) => self.check(s, base)?,
            };
            let otherwise = match node.get("else") {
                None => ALWAYS.clone(),
                Some(s) => self.check(s, base)?,
            };
            parts.push(if_check(self.check(cond, base)?, then, otherwise));
        }
        if let Some(r) = node.str("$ref") {
            parts.push(self.ref_(r, base)?);
        }
        if self.draft != Draft::Draft7
            && let Some(r) = node.str("$dynamicRef")
        {
            parts.push(self.dynamic_ref(r, base)?);
        }
        Ok(())
    }

    fn union(
        &mut self,
        branches: &'a [Value],
        base: &str,
        exactly_one: bool,
    ) -> Result<Check, CompileError> {
        if let Some(check) = const_union(branches, exactly_one) {
            return Ok(check);
        }
        if let Some(check) = self.tagged(branches, base)? {
            return Ok(check);
        }
        let checks = branches
            .iter()
            .map(|s| self.check(s, base))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(if exactly_one {
            one_check(checks)
        } else {
            any_of(checks)
        })
    }

    fn ref_(&mut self, r: &str, base: &str) -> Result<Check, CompileError> {
        let target = self.r.resolve(r, base)?;
        let check = self.check(target.node, &target.base)?;
        Ok(if self.dynamic && target.base != base {
            scoped_check(self.scope.clone(), target.base, check)
        } else {
            check
        })
    }

    fn dynamic_ref(&mut self, r: &str, base: &str) -> Result<Check, CompileError> {
        let Some((initial, name)) = self.bookended(r, base)? else {
            return self.ref_(r, base);
        };
        let fallback = self.check(initial.node, &initial.base)?;
        let found = Arc::new(OnceLock::new());
        self.pending.push(PendingLookup {
            name,
            found: found.clone(),
        });
        let scope = self.scope.clone();
        Ok(Arc::new(move |v| {
            let found: &HashMap<String, Weak<DynCheck>> =
                found.get().expect("dynamic lookups are filled at compile");
            match scope.find(|uri| found.get(uri).and_then(Weak::upgrade)) {
                Some(check) => deeper(|| false, || check(v)),
                None => fallback(v),
            }
        }))
    }

    /// The initial target and anchor name of a `$dynamicRef` that resolves dynamically, or None for a plain ref.
    fn bookended(
        &mut self,
        r: &str,
        base: &str,
    ) -> Result<Option<(Resolved<'a>, String)>, CompileError> {
        let initial = self.r.resolve(r, base)?;
        let uri = resolve_uri(r, base);
        let doc_len = document_of(&uri).len();
        let name = if uri.len() > doc_len {
            uri[doc_len + 1..].to_string()
        } else {
            String::new()
        };
        let anchored =
            initial.node.get("$dynamicAnchor").and_then(Value::as_str) == Some(name.as_str());
        if name.is_empty() || name.starts_with('/') || !anchored {
            return Ok(None);
        }
        if !self.dynamic {
            return Err(CompileError::Restart);
        }
        Ok(Some((initial, name)))
    }

    /// anyOf/oneOf whose branches are all objects with a distinct required const on one key: the tag picks the
    /// branch.
    fn tagged(&mut self, branches: &'a [Value], base: &str) -> Result<Option<Check>, CompileError> {
        if branches.len() < 2 {
            return Ok(None);
        }
        let mut resolved: Vec<&'a SchemaObject> = Vec::new();
        for branch in branches {
            let Value::Object(b) = branch else {
                return Ok(None);
            };
            let r = if b.len() == 1 {
                b.get("$ref").and_then(Value::as_str)
            } else {
                None
            };
            let node = match r {
                None => branch,
                Some(r) => {
                    let base = self.r.base_for(branch, base);
                    self.r.resolve(r, &base)?.node
                }
            };
            let Value::Object(node) = node else {
                return Ok(None);
            };
            resolved.push(node);
        }
        let Some(Value::Object(first)) = resolved[0].get("properties") else {
            return Ok(None);
        };
        // Object.keys order: an index key is the first candidate.
        for key in js_keys(first) {
            let tags: Vec<Option<&Value>> = resolved.iter().map(|s| tag_of(s, key)).collect();
            if tags.iter().any(Option::is_none) {
                continue;
            }
            let tags: Vec<Value> = tags.into_iter().flatten().cloned().collect();
            let distinct =
                (0..tags.len()).all(|i| (0..i).all(|j| !strict_equal(&tags[i], &tags[j])));
            if !distinct {
                continue;
            }
            let checks = branches
                .iter()
                .map(|s| self.check(s, base))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(Some(tagged_check(key.clone(), tags, checks)));
        }
        Ok(None)
    }

    fn string_group(
        &mut self,
        node: View<'a, '_>,
        strict: bool,
    ) -> Result<Option<Check>, CompileError> {
        let min = number(node.get("minLength")).unwrap_or(0.0);
        let max = number(node.get("maxLength")).unwrap_or(f64::INFINITY);
        let re = match node.str("pattern") {
            Some(pattern) => Some(shared_regex(pattern)?),
            None => None,
        };
        let format = match (self.formats, node.str("format")) {
            (Some(formats), Some(format)) => formats.get(format).cloned(),
            _ => None,
        };
        if min == 0.0 && max == f64::INFINITY && re.is_none() && format.is_none() {
            return Ok(None);
        }
        Ok(Some(string_check(strict, min, max, re, format)))
    }

    fn number_group(&mut self, node: View<'a, '_>, mode: u8) -> Option<Check> {
        let min = bound(node.get("minimum"));
        let max = bound(node.get("maximum"));
        let xmin = bound(node.get("exclusiveMinimum"));
        let xmax = bound(node.get("exclusiveMaximum"));
        let multiple_of = bound(node.get("multipleOf"));
        if [min, max, xmin, xmax, multiple_of]
            .iter()
            .all(Option::is_none)
        {
            return None;
        }
        let inf = f64::INFINITY;
        Some(number_check(
            mode,
            min.unwrap_or(-inf),
            max.unwrap_or(inf),
            xmin.unwrap_or(-inf),
            xmax.unwrap_or(inf),
            multiple_of,
        ))
    }

    fn object_group(
        &mut self,
        node: View<'a, '_>,
        base: &str,
        strict: bool,
    ) -> Result<Option<Check>, CompileError> {
        let only_core = OBJECT_EXTRAS.iter().all(|k| node.get(k).is_none());
        // A schema with only the core object keywords gets one closure that also does the type guard.
        let guard = if only_core {
            if strict { Guard::Strict } else { Guard::Loose }
        } else {
            Guard::None
        };
        let core = self.object_core(node, base, guard)?;
        if core.is_some() && only_core {
            return Ok(core);
        }
        let mut parts: Vec<Check> = core.into_iter().collect();
        if let Some(names) = node.get("propertyNames") {
            parts.push(property_names_check(self.check(names, base)?));
        }
        let min_properties = number(node.get("minProperties"));
        let max_properties = number(node.get("maxProperties"));
        if min_properties.is_some() || max_properties.is_some() {
            parts.push(property_count_check(
                min_properties.unwrap_or(0.0),
                max_properties.unwrap_or(f64::INFINITY),
            ));
        }
        let mut dependent_required: Vec<(String, Vec<Value>)> = Vec::new();
        let mut dependent_schemas: Vec<(String, Check)> = Vec::new();
        if self.draft != Draft::Draft7 {
            for (k, list) in entries(node.get("dependentRequired")) {
                if let Value::Array(list) = list {
                    dependent_required.push((k.clone(), list.clone()));
                }
            }
            for (k, s) in entries(node.get("dependentSchemas")) {
                dependent_schemas.push((k.clone(), self.check(s, base)?));
            }
        }
        for (k, d) in entries(node.get("dependencies")) {
            if let Value::Array(list) = d {
                dependent_required.push((k.clone(), list.clone()));
            } else {
                dependent_schemas.push((k.clone(), self.check(d, base)?));
            }
        }
        if !dependent_required.is_empty() {
            parts.push(dependent_required_check(dependent_required));
        }
        if !dependent_schemas.is_empty() {
            parts.push(dependent_schemas_check(dependent_schemas));
        }
        if parts.is_empty() {
            return Ok(if strict {
                Some(IS_OBJECT.clone())
            } else {
                None
            });
        }
        Ok(Some(guard_object(and(parts), strict)))
    }

    fn object_core(
        &mut self,
        node: View<'a, '_>,
        base: &str,
        guard: Guard,
    ) -> Result<Option<Check>, CompileError> {
        static EMPTY: OnceLock<SchemaObject> = OnceLock::new();
        let empty = EMPTY.get_or_init(SchemaObject::new);
        let properties = node.object("properties").unwrap_or(empty);
        let required: Vec<&str> = node
            .array("required")
            .map(|list| list.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let patterns = node.object("patternProperties").unwrap_or(empty);
        let additional = node.get("additionalProperties");
        let keys: Vec<&'a String> = js_keys(properties).collect();
        if keys.len() + required.len() + patterns.len() == 0
            && matches!(additional, None | Some(Value::Bool(true)))
        {
            return Ok(None);
        }
        let mut entries: Vec<Entry> = Vec::new();
        for (k, s) in js_entries(properties) {
            let check = self.check(s, base)?;
            entries.push(Entry {
                key: k.clone(),
                check,
                required: required.contains(&k.as_str()),
            });
        }
        let extra_required: Vec<String> = required
            .iter()
            .filter(|k| !properties.contains_key(**k))
            .map(|k| k.to_string())
            .collect();
        let mut pats = Vec::new();
        for (p, s) in js_entries(patterns) {
            pats.push((shared_regex(p)?, self.check(s, base)?));
        }
        let extra = match additional {
            None | Some(Value::Bool(true)) => None,
            Some(s) => Some(self.check(s, base)?),
        };
        let closed = additional == Some(&Value::Bool(false));
        if pats.is_empty() && extra_required.is_empty() && (extra.is_none() || closed) {
            let required_count = keys
                .iter()
                .filter(|k| required.contains(&k.as_str()))
                .count();
            return Ok(Some(declared_object(
                entries,
                required_count,
                closed,
                guard,
            )));
        }
        let keys = keys.into_iter().cloned().collect();
        Ok(Some(open_object(
            entries,
            keys,
            extra_required,
            pats,
            extra,
            guard,
        )))
    }

    fn array_group(
        &mut self,
        node: View<'a, '_>,
        base: &str,
        strict: bool,
    ) -> Result<Option<Check>, CompileError> {
        let mut prefix: &'a [Value] = &[];
        let rest: Option<&'a Value>;
        if let Some(items) = node.array("items") {
            prefix = items;
            rest = node.get("additionalItems");
        } else {
            if self.draft != Draft::Draft7
                && let Some(items) = node.array("prefixItems")
            {
                prefix = items;
            }
            rest = node.get("items");
        }
        let prefix_checks = prefix
            .iter()
            .map(|s| self.check(s, base))
            .collect::<Result<Vec<_>, _>>()?;
        let rest_check = match rest {
            None | Some(Value::Bool(true)) => None,
            Some(s) => Some(self.check(s, base)?),
        };
        let min_items = number(node.get("minItems"));
        let max_items = number(node.get("maxItems"));
        let unique = node.get("uniqueItems") == Some(&Value::Bool(true));
        if node.get("contains").is_none()
            && !unique
            && (!prefix_checks.is_empty() || rest_check.is_some())
        {
            // The common array: one closure for the guard, the length bounds and the items.
            let guard = if strict { Guard::Strict } else { Guard::Loose };
            return Ok(Some(list_check(
                guard,
                min_items.unwrap_or(0.0),
                max_items.unwrap_or(f64::INFINITY),
                prefix_checks,
                rest_check,
            )));
        }
        let mut parts: Vec<Check> = Vec::new();
        if !prefix_checks.is_empty() || rest_check.is_some() {
            parts.push(items_check(prefix_checks, rest_check));
        }
        if min_items.is_some() || max_items.is_some() {
            parts.push(length_check(
                min_items.unwrap_or(0.0),
                max_items.unwrap_or(f64::INFINITY),
            ));
        }
        if let Some(contains) = node.get("contains") {
            let draft7 = self.draft == Draft::Draft7;
            let min = if draft7 {
                1.0
            } else {
                number(node.get("minContains")).unwrap_or(1.0)
            };
            let max = if draft7 {
                f64::INFINITY
            } else {
                number(node.get("maxContains")).unwrap_or(f64::INFINITY)
            };
            parts.push(contains_check(self.check(contains, base)?, min, max));
        }
        if unique {
            parts.push(UNIQUE_CHECK.clone());
        }
        if parts.is_empty() {
            return Ok(if strict { Some(IS_ARRAY.clone()) } else { None });
        }
        Ok(Some(guard_array(and(parts), strict)))
    }

    /// The annotating check of a schema evaluated in place (only below `unevaluatedProperties`/`unevaluatedItems`).
    pub fn annotating(
        &mut self,
        node: &'a Value,
        base: &str,
    ) -> Result<AnnotatingCheck, CompileError> {
        let o = match node {
            Value::Bool(true) => return Ok(ANNOTATING_TRUE.clone()),
            Value::Bool(false) => return Ok(ANNOTATING_FALSE.clone()),
            Value::Object(o) => o,
            _ => return Err(not_a_schema(node)),
        };
        let key = node_key(node);
        if let Some(cached) = self.annotating_cache.get(&key) {
            self.indirected |= self.building_annotating.contains(&key);
            return Ok(cached.clone());
        }
        let slot: AnnotatingSlot = Arc::new(OnceLock::new());
        self.annotating_cache
            .insert(key, indirect_annotating(slot.clone()));
        self.building_annotating.insert(key);
        let b = self.r.base_for(node, base);
        let check = grow(|| self.build_annotating(View::whole(o), Some(node), &b));
        self.building_annotating.remove(&key);
        let check = check?;
        let _ = slot.set(Arc::downgrade(&check));
        self.annotating_cache.insert(key, check.clone());
        self.fill_late_lookups()?;
        Ok(check)
    }

    /// The annotating check of `node` without the keywords in `skip`, uncached: upstream's annotating check of a
    /// copy of the object without them (the explainer's `rest`).
    pub fn annotating_without(
        &mut self,
        node: &'a Value,
        skip: &[&str],
        base: &str,
    ) -> Result<AnnotatingCheck, CompileError> {
        let Value::Object(o) = node else {
            return self.annotating(node, base);
        };
        let view = View {
            o,
            skip_annotating: false,
            skip,
        };
        let check = self.build_annotating(view, None, base)?;
        self.fill_late_lookups()?;
        Ok(check)
    }

    fn build_annotating(
        &mut self,
        node: View<'a, '_>,
        resource: Option<&'a Value>,
        base: &str,
    ) -> Result<AnnotatingCheck, CompileError> {
        let annotates = node.keys().any(|k| ANNOTATING.contains(&k.as_str()));
        let rest = View {
            skip_annotating: true,
            ..node
        };
        let plain = self.plain(rest, base)?;
        let mut parts: Vec<AnnotatingCheck> = Vec::new();
        if annotates {
            self.annotating_parts(node, base, &mut parts)?;
        }
        let all = if parts.is_empty() {
            ignore_annotations(plain)
        } else {
            annotate_all(plain, parts)
        };
        let own = if node.get("unevaluatedProperties").is_some()
            || node.get("unevaluatedItems").is_some()
        {
            isolate_annotations(all)
        } else {
            all
        };
        Ok(match resource {
            Some(resource) if self.dynamic && self.r.is_resource(resource, base) => {
                scoped_annotating(self.scope.clone(), base.to_string(), own)
            }
            _ => own,
        })
    }

    fn annotating_parts(
        &mut self,
        node: View<'a, '_>,
        base: &str,
        parts: &mut Vec<AnnotatingCheck>,
    ) -> Result<(), CompileError> {
        if node.get("properties").is_some()
            || node.get("patternProperties").is_some()
            || node.get("additionalProperties").is_some()
        {
            let mut props = Vec::new();
            for (k, s) in entries(node.get("properties")) {
                props.push((k.clone(), self.check(s, base)?));
            }
            let mut pats = Vec::new();
            for (p, s) in entries(node.get("patternProperties")) {
                pats.push((shared_regex(p)?, self.check(s, base)?));
            }
            let extra = match node.get("additionalProperties") {
                None => None,
                Some(s) => Some(self.check(s, base)?),
            };
            parts.push(annotate_object(props, pats, extra));
        }
        if node.get("prefixItems").is_some()
            || node.get("items").is_some()
            || node.get("contains").is_some()
        {
            let prefix: &'a [Value] = node
                .array("prefixItems")
                .or_else(|| node.array("items"))
                .map_or(&[], |v| v);
            let rest = if node.array("items").is_some() {
                node.get("additionalItems")
            } else {
                node.get("items")
            };
            let prefix_checks = prefix
                .iter()
                .map(|s| self.check(s, base))
                .collect::<Result<Vec<_>, _>>()?;
            let rest_check = match rest {
                None => None,
                Some(s) => Some(self.check(s, base)?),
            };
            let contains = match node.get("contains") {
                None => None,
                Some(s) => Some(self.check(s, base)?),
            };
            parts.push(annotate_array(
                prefix_checks,
                rest_check,
                contains,
                number(node.get("minContains")).unwrap_or(1.0),
                number(node.get("maxContains")).unwrap_or(f64::INFINITY),
            ));
        }
        if let Some(all) = node.array("allOf") {
            for s in all {
                parts.push(self.annotating(s, base)?);
            }
        }
        if let Some(any) = node.array("anyOf") {
            let branches = any
                .iter()
                .map(|s| self.annotating(s, base))
                .collect::<Result<Vec<_>, _>>()?;
            parts.push(annotate_any(branches, false));
        }
        if let Some(one) = node.array("oneOf") {
            let branches = one
                .iter()
                .map(|s| self.annotating(s, base))
                .collect::<Result<Vec<_>, _>>()?;
            parts.push(annotate_any(branches, true));
        }
        if let Some(cond) = node.get("if") {
            let then = match node.get("then") {
                None => None,
                Some(s) => Some(self.annotating(s, base)?),
            };
            let otherwise = match node.get("else") {
                None => None,
                Some(s) => Some(self.annotating(s, base)?),
            };
            parts.push(annotate_if(self.annotating(cond, base)?, then, otherwise));
        }
        if let Some(r) = node.str("$ref") {
            parts.push(self.annotating_ref(r, base)?);
        }
        if let Some(r) = node.str("$dynamicRef") {
            parts.push(self.annotating_dynamic_ref(r, base)?);
        }
        for (k, s) in entries(node.get("dependentSchemas")) {
            parts.push(annotate_dependent(k.clone(), self.annotating(s, base)?));
        }
        if let Some(s) = node.get("unevaluatedProperties") {
            parts.push(unevaluated_properties(self.check(s, base)?));
        }
        if let Some(s) = node.get("unevaluatedItems") {
            parts.push(unevaluated_items(self.check(s, base)?));
        }
        Ok(())
    }

    fn annotating_ref(&mut self, r: &str, base: &str) -> Result<AnnotatingCheck, CompileError> {
        let target = self.r.resolve(r, base)?;
        let check = self.annotating(target.node, &target.base)?;
        Ok(if self.dynamic && target.base != base {
            scoped_annotating(self.scope.clone(), target.base, check)
        } else {
            check
        })
    }

    fn annotating_dynamic_ref(
        &mut self,
        r: &str,
        base: &str,
    ) -> Result<AnnotatingCheck, CompileError> {
        let Some((initial, name)) = self.bookended(r, base)? else {
            return self.annotating_ref(r, base);
        };
        let fallback = self.annotating(initial.node, &initial.base)?;
        let found = Arc::new(OnceLock::new());
        self.pending_annotating.push(PendingLookup {
            name,
            found: found.clone(),
        });
        let scope = self.scope.clone();
        Ok(Arc::new(move |v, a| {
            let found: &HashMap<String, Weak<DynAnnotating>> =
                found.get().expect("dynamic lookups are filled at compile");
            match scope.find(|uri| found.get(uri).and_then(Weak::upgrade)) {
                Some(check) => deeper(|| false, || check(v, a)),
                None => fallback(v, a),
            }
        }))
    }
}

fn not_a_schema(node: &Value) -> CompileError {
    CompileError::Invalid(format!(
        "A schema must be an object or a boolean, got {}",
        pi_js::stringify(node)
    ))
}

/// Keywords that never affect a check.
pub const NEUTRAL_KEYWORDS: [&str; 16] = [
    "$schema",
    "$comment",
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "readOnly",
    "writeOnly",
    "$defs",
    "definitions",
    "contentEncoding",
    "contentMediaType",
    "minContains",
    "maxContains",
    "$vocabulary",
];

// The object keywords besides the core (properties, required, patternProperties, additionalProperties).
const OBJECT_EXTRAS: [&str; 6] = [
    "propertyNames",
    "minProperties",
    "maxProperties",
    "dependentRequired",
    "dependentSchemas",
    "dependencies",
];

// The keywords an annotating check handles itself; every other keyword compiles into its plain part.
const ANNOTATING: [&str; 20] = [
    "properties",
    "patternProperties",
    "additionalProperties",
    "prefixItems",
    "items",
    "additionalItems",
    "contains",
    "minContains",
    "maxContains",
    "allOf",
    "anyOf",
    "oneOf",
    "if",
    "then",
    "else",
    "$ref",
    "$dynamicRef",
    "dependentSchemas",
    "unevaluatedProperties",
    "unevaluatedItems",
];

/// anyOf/oneOf whose branches are all `{ const: primitive }`: an enum (distinct values make oneOf the same).
fn const_union(branches: &[Value], exactly_one: bool) -> Option<Check> {
    let mut values: Vec<Value> = Vec::new();
    for branch in branches {
        let Value::Object(b) = branch else {
            return None;
        };
        let value = b.get("const")?;
        if b.keys()
            .any(|k| k != "const" && !NEUTRAL_KEYWORDS.contains(&k.as_str()))
        {
            return None;
        }
        if value.is_object() || value.is_array() {
            return None;
        }
        if exactly_one && values.iter().any(|x| strict_equal(x, value)) {
            return None;
        }
        values.push(value.clone());
    }
    Some(enum_check(&values))
}

/// `anyOf`: its bare-type branches (`nullable` gives one) run as one type test.
fn any_of(checks: Vec<Check>) -> Check {
    let mut types: Vec<&'static str> = Vec::new();
    let mut rest: Vec<Check> = Vec::new();
    for check in checks {
        match bare_type_of(&check) {
            Some(t) => types.push(t),
            None => rest.push(check),
        }
    }
    if types.is_empty() {
        any_check(rest)
    } else {
        masked_any_check(type_mask(types), rest)
    }
}

// BARE_TYPES: the type name of a module-level type check.
fn bare_type_of(check: &Check) -> Option<&'static str> {
    TYPE_CHECKS
        .iter()
        .find(|(_, c)| std::ptr::addr_eq(Arc::as_ptr(c), Arc::as_ptr(check)))
        .map(|(t, _)| *t)
}

// The tag of a tagged-union branch: a primitive const on a required property of an object schema.
fn tag_of<'v>(branch: &'v SchemaObject, key: &str) -> Option<&'v Value> {
    if branch.get("type").and_then(Value::as_str) != Some("object") {
        return None;
    }
    let required = branch.get("required")?.as_array()?;
    if !required.iter().any(|k| k.as_str() == Some(key)) {
        return None;
    }
    let tag = branch
        .get("properties")?
        .as_object()?
        .get(key)?
        .as_object()?
        .get("const")?;
    if tag.is_object() || tag.is_array() {
        None
    } else {
        Some(tag)
    }
}

/// A number keyword's value. Upstream also takes a bigint (TypeBox's `Type.BigInt` bounds); JSON has only numbers.
fn bound(value: Option<&Value>) -> Option<Bound> {
    value.and_then(Value::as_f64)
}

fn number(value: Option<&Value>) -> Option<f64> {
    value.and_then(Value::as_f64)
}

/// `entries(x)`: the members of an object schema keyword in `Object.entries` order (`js_entries`).
fn entries(value: Option<&Value>) -> impl Iterator<Item = (&String, &Value)> {
    value
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(js_entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compiles_a_recursive_schema() {
        let schema = json!({ "$defs": { "n": { "anyOf": [{ "type": "null" }, { "type": "array", "items": { "$ref": "#/$defs/n" } }] } }, "$ref": "#/$defs/n" });
        let options = CompileOptions::default();
        let check = Compiler::new(&schema, &options, false).root().unwrap();
        assert!(check(&json!([[null], []])));
        assert!(!check(&json!([[1]])));
        assert!(crate::resolver::is_schema_object(&schema));
    }

    // Expected values from upstream at the pin, run with node.
    #[test]
    fn a_dynamic_lookup_sees_the_anchors_of_documents_its_targets_load() {
        // `r.json#a` (x) compiles only as a lookup target, after the lookup of `b` from qref is filled; it loads
        // other.json, whose `b` anchor is the outermost in scope when qref is checked through it.
        let schema = json!({
            "$id": "https://ex.test/r.json",
            "$defs": {
                "x": { "$dynamicAnchor": "a", "$ref": "other.json" },
                "qref": { "$dynamicRef": "w.json#b" },
            },
            "properties": {
                "first": { "$ref": "#/$defs/qref" },
                "second": { "$dynamicRef": "z.json#a" },
            },
        });
        let schemas = [
            (
                "https://ex.test/z.json",
                json!({ "$id": "https://ex.test/z.json", "$dynamicAnchor": "a", "type": "boolean" }),
            ),
            (
                "https://ex.test/w.json",
                json!({ "$id": "https://ex.test/w.json", "$dynamicAnchor": "b", "type": "number" }),
            ),
            (
                "https://ex.test/other.json",
                json!({
                    "$id": "https://ex.test/other.json",
                    "$ref": "r.json#/$defs/qref",
                    "$defs": { "b": { "$dynamicAnchor": "b", "type": "string" } },
                }),
            ),
        ];
        let options = CompileOptions {
            schemas: Some(
                schemas
                    .into_iter()
                    .map(|(uri, s)| (uri.to_string(), s))
                    .collect(),
            ),
            ..CompileOptions::default()
        };
        let validator = crate::compile(&schema, &options).unwrap();
        for (value, valid) in [
            (json!({ "second": "s" }), true),
            (json!({ "second": 1 }), false),
            (json!({ "second": true }), false),
            (json!({ "first": 1 }), true),
            (json!({ "first": "s" }), false),
        ] {
            assert_eq!(validator.check(&value), Ok(valid), "{value}");
        }
    }

    #[test]
    fn a_malformed_escape_in_a_ref_fragment_is_a_malformed_uri() {
        let options = CompileOptions::default();
        let reject = CompileOptions {
            unresolved_refs: Some(crate::types::UnresolvedRefs::Reject),
            ..CompileOptions::default()
        };
        for schema in [
            json!({ "$defs": { "a": { "type": "string" } }, "$ref": "#/$defs/a%" }),
            json!({ "$defs": { "a%zz": { "type": "string" } }, "$ref": "#/$defs/a%zz" }),
        ] {
            assert_eq!(
                crate::compile(&schema, &options).err().unwrap().to_string(),
                "URI malformed"
            );
            // With `unresolvedRefs: "reject"` the reference names nothing and is `false`.
            assert!(
                !crate::compile(&schema, &reject)
                    .unwrap()
                    .check(&json!("a"))
                    .unwrap()
            );
        }
    }

    #[test]
    fn a_pointer_into_an_array_length_names_a_number() {
        let reject = CompileOptions {
            unresolved_refs: Some(crate::types::UnresolvedRefs::Reject),
            ..CompileOptions::default()
        };
        for schema in [
            json!({ "items": [1], "$ref": "#/items/length" }),
            json!({ "prefixItems": [{ "type": "string" }], "$ref": "#/prefixItems/length" }),
        ] {
            for options in [CompileOptions::default(), reject.clone()] {
                assert_eq!(
                    crate::compile(&schema, &options).err().unwrap().to_string(),
                    "A schema must be an object or a boolean, got 1"
                );
            }
        }
    }
}
