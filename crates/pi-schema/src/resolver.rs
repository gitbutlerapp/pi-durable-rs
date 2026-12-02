//! Port of packages/schema/src/resolver.ts at upstream 0b251093e.
//!
//! Reference resolution of one compile: schema resources, anchors and JSON Pointers over the root schema and the
//! registered documents. A Resolver lives only while a schema compiles (or while its errors are explained).
//!
//! Deviations: upstream keys its maps by schema object identity; Rust keys them by the address of the borrowed
//! `Value`, which stays put while the Resolver borrows the schema. `new URL(ref, base)` is the `url` crate, which
//! implements the same WHATWG URL Standard. A JSON Pointer that steps into an array's `length` (`Object.hasOwn`
//! holds for it) yields a number with no place in the schema; `length_value` keeps one `Value` per distinct length
//! for the life of the process, so the target can be borrowed like every other.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use indexmap::IndexMap;
use serde_json::Value;

use crate::checks::grow;
use crate::shared::{js_entries, js_order};
use crate::types::{CompileError, CompileOptions, Draft, JsonSchema, UnresolvedRefs};

/// A schema and the base URI its references resolve against.
#[derive(Clone, Debug)]
pub struct Resolved<'a> {
    pub node: &'a Value,
    pub base: String,
}

/// The base URI of a root schema without `$id`; relative references resolve against it.
pub const DEFAULT_BASE: &str = "https://json-schema.invalid/root.json";

static FALSE: Value = Value::Bool(false);

/// The address of a schema node, its identity in the resolver's and compiler's maps.
pub fn node_key(node: &Value) -> *const Value {
    node as *const Value
}

/// Resolves references in the root schema and the registered documents. The schema is indexed on the first
/// reference or the first `$id` a walker meets, so a schema with neither is never walked for identifiers.
pub struct Resolver<'a> {
    pub draft: Draft,
    /// The base URI the root schema is walked from; walkers apply the root's own `$id` through `base_for`.
    pub root_base: String,
    /// Schema object to the base URI it was indexed under.
    pub base_of: HashMap<*const Value, String>,
    /// URI (with a `#name` fragment) of every `$dynamicAnchor`, to its schema.
    pub dynamic_anchors: IndexMap<String, &'a Value>,
    root: &'a JsonSchema,
    options: &'a CompileOptions,
    registry: HashMap<String, &'a JsonSchema>,
    reject_unresolved: bool,
    /// The references that named nothing and resolved to `false` (with `unresolvedRefs: "reject"`).
    unresolved: HashSet<String>,
    resources: HashMap<String, &'a Value>,
    anchors: HashMap<String, &'a Value>,
    indexed: bool,
}

impl<'a> Resolver<'a> {
    pub fn new(root: &'a JsonSchema, options: &'a CompileOptions) -> Self {
        Resolver {
            draft: if options.draft == Some(Draft::Draft7) {
                Draft::Draft7
            } else {
                Draft::Draft2020_12
            },
            root_base: DEFAULT_BASE.to_string(),
            base_of: HashMap::new(),
            dynamic_anchors: IndexMap::new(),
            root,
            options,
            registry: HashMap::new(),
            reject_unresolved: options.unresolved_refs == Some(UnresolvedRefs::Reject),
            unresolved: HashSet::new(),
            resources: HashMap::new(),
            anchors: HashMap::new(),
            indexed: false,
        }
    }

    /// The base URI of `node`, whose parent has `base`: its `$id` changes it, unless draft 7 makes the `$id` inert.
    /// Once the schema is indexed, the indexed base (a resolved reference target already has its own).
    pub fn base_for(&mut self, node: &'a Value, base: &str) -> String {
        if let Some(indexed) = self.base_of.get(&node_key(node)) {
            return indexed.clone();
        }
        let Some(id) = node.get("$id").and_then(Value::as_str) else {
            return base.to_string();
        };
        // Index before applying an `$id`: a caller's `base` may already include it, and the index applies it once.
        if !self.indexed {
            self.ensure_indexed();
            if let Some(indexed) = self.base_of.get(&node_key(node)) {
                return indexed.clone();
            }
        }
        if self.draft == Draft::Draft7
            && (node.get("$ref").is_some_and(Value::is_string) || id.starts_with('#'))
        {
            return base.to_string();
        }
        document_of(&resolve_uri(id, base)).to_string()
    }

    /// Indexes the root schema and the registered documents' URIs (once).
    pub fn ensure_indexed(&mut self) {
        if self.indexed {
            return;
        }
        self.indexed = true;
        if let Some(schemas) = &self.options.schemas {
            // `Object.entries` order: two URIs can name one document, and the later one wins.
            let mut schemas: Vec<(&String, &JsonSchema)> = schemas.iter().collect();
            js_order(&mut schemas);
            for (uri, schema) in schemas {
                self.registry.insert(
                    document_of(&resolve_uri(uri, DEFAULT_BASE)).to_string(),
                    schema,
                );
            }
        }
        self.resources.insert(DEFAULT_BASE.to_string(), self.root);
        self.index(self.root, DEFAULT_BASE);
    }

    /// The schema a reference names, with the base URI it compiles under. Fails if it names nothing, or, with
    /// `unresolvedRefs: "reject"`, resolves to `false`, the schema no value passes.
    pub fn resolve(&mut self, r#ref: &str, base: &str) -> Result<Resolved<'a>, CompileError> {
        self.ensure_indexed();
        if !self.reject_unresolved {
            return self.find(r#ref, base);
        }
        match self.find(r#ref, base) {
            Ok(resolved) => Ok(resolved),
            Err(_) => {
                self.unresolved.insert(resolve_uri(r#ref, base));
                Ok(Resolved {
                    node: &FALSE,
                    base: base.to_string(),
                })
            }
        }
    }

    /// Whether `ref`, from `base`, named nothing and resolved to `false`.
    pub fn is_unresolved(&self, r#ref: &str, base: &str) -> bool {
        self.unresolved.contains(&resolve_uri(r#ref, base))
    }

    fn find(&mut self, r#ref: &str, base: &str) -> Result<Resolved<'a>, CompileError> {
        let uri = resolve_uri(r#ref, base);
        let doc = document_of(&uri).to_string();
        let fragment = if uri.len() > doc.len() {
            decode_uri_component(&uri[doc.len() + 1..])?
        } else {
            String::new()
        };
        let root = match self.resources.get(&doc) {
            Some(root) => Some(*root),
            None => self.load(&doc),
        };
        let Some(root) = root else {
            return Err(CompileError::Invalid(format!(
                "Unresolved $ref {ref} (no schema registered for {doc})"
            )));
        };
        if fragment.is_empty() {
            return Ok(Resolved {
                node: root,
                base: doc,
            });
        }
        if fragment.starts_with('/') {
            return self.pointer(root, &doc, &fragment);
        }
        let Some(target) = self.anchors.get(&format!("{doc}#{fragment}")).copied() else {
            return Err(CompileError::Invalid(format!(
                "Unresolved $ref {ref} (no anchor {fragment} in {doc})"
            )));
        };
        let base = self.base_of.get(&node_key(target)).cloned().unwrap_or(doc);
        Ok(Resolved { node: target, base })
    }

    /// Whether `node` is the root of the schema resource at `base`.
    pub fn is_resource(&mut self, node: &Value, base: &str) -> bool {
        self.ensure_indexed();
        self.resources
            .get(base)
            .is_some_and(|r| std::ptr::eq(*r, node))
    }

    // Walks only keywords that hold subschemas (on a stack with room for a deeply nested schema): an `$id` inside `enum`, `const` or an unknown keyword names nothing.
    fn index(&mut self, node: &'a Value, base: &str) {
        let Value::Object(o) = node else { return };
        if self.base_of.contains_key(&node_key(node)) {
            return;
        }
        let mut b = base.to_string();
        // In draft 7 a `$ref` makes every sibling keyword, `$id` included, inert.
        let ref_only = self.draft == Draft::Draft7 && o.get("$ref").is_some_and(Value::is_string);
        if !ref_only && let Some(id) = o.get("$id").and_then(Value::as_str) {
            if self.draft == Draft::Draft7 && id.starts_with('#') {
                self.anchors
                    .insert(format!("{}{id}", document_of(&b)), node);
            } else {
                let uri = resolve_uri(id, &b);
                b = document_of(&uri).to_string();
                self.resources.insert(b.clone(), node);
                if uri.len() > b.len() + 1 {
                    self.anchors.insert(uri, node);
                }
            }
        }
        self.base_of.insert(node_key(node), b.clone());
        if ref_only {
            return;
        }
        if self.draft != Draft::Draft7 {
            if let Some(anchor) = o.get("$anchor").and_then(Value::as_str) {
                self.anchors.insert(format!("{b}#{anchor}"), node);
            }
            if let Some(anchor) = o.get("$dynamicAnchor").and_then(Value::as_str) {
                self.anchors.insert(format!("{b}#{anchor}"), node);
                self.dynamic_anchors.insert(format!("{b}#{anchor}"), node);
            }
        }
        for key in SCHEMA_KEYWORDS {
            if let Some(child) = o.get(key) {
                grow(|| self.index(child, &b));
            }
        }
        for key in MAP_KEYWORDS {
            if let Some(Value::Object(map)) = o.get(key) {
                for (_, child) in js_entries(map) {
                    grow(|| self.index(child, &b));
                }
            }
        }
        for key in ARRAY_KEYWORDS {
            if let Some(Value::Array(list)) = o.get(key) {
                for child in list {
                    grow(|| self.index(child, &b));
                }
            }
        }
    }

    fn load(&mut self, doc: &str) -> Option<&'a JsonSchema> {
        let schema = *self.registry.get(doc)?;
        self.resources.insert(doc.to_string(), schema);
        self.index(schema, doc);
        Some(schema)
    }

    fn pointer(
        &self,
        root: &'a Value,
        base: &str,
        fragment: &str,
    ) -> Result<Resolved<'a>, CompileError> {
        let mut node = root;
        let mut b = base.to_string();
        for raw in fragment.split('/').skip(1) {
            let key = raw.replace("~1", "/").replace("~0", "~");
            let next = match node {
                Value::Object(o) => o.get(&key),
                Value::Array(list) if key == "length" => Some(length_value(list.len())),
                Value::Array(list) => array_index(&key).and_then(|i| list.get(i)),
                _ => None,
            };
            let Some(next) = next else {
                return Err(CompileError::Invalid(format!(
                    "Unresolved $ref #{fragment} in {base}"
                )));
            };
            node = next;
            if (node.is_object() || node.is_array())
                && let Some(indexed) = self.base_of.get(&node_key(node))
            {
                b = indexed.clone();
            }
        }
        Ok(Resolved { node, base: b })
    }
}

// An array's own property name for an index: the canonical decimal form of a number below its length.
fn array_index(key: &str) -> Option<usize> {
    let i: usize = key.parse().ok()?;
    (i.to_string() == key).then_some(i)
}

// An array's `length` as a number with a 'static address: one leaked `Value` per distinct length, only for a
// pointer into `length`, which no valid schema has.
fn length_value(len: usize) -> &'static Value {
    static LENGTHS: LazyLock<Mutex<HashMap<usize, &'static Value>>> =
        LazyLock::new(Default::default);
    let mut lengths = LENGTHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    lengths
        .entry(len)
        .or_insert_with(|| Box::leak(Box::new(Value::from(len))))
}

const SCHEMA_KEYWORDS: [&str; 12] = [
    "additionalProperties",
    "propertyNames",
    "contains",
    "not",
    "if",
    "then",
    "else",
    "unevaluatedProperties",
    "unevaluatedItems",
    "additionalItems",
    "contentSchema",
    "items",
];

const MAP_KEYWORDS: [&str; 6] = [
    "properties",
    "patternProperties",
    "$defs",
    "definitions",
    "dependentSchemas",
    "dependencies",
];

const ARRAY_KEYWORDS: [&str; 5] = ["allOf", "anyOf", "oneOf", "prefixItems", "items"];

/// Whether `value` is a schema object (not `true`/`false`, an array or a primitive).
pub fn is_schema_object(value: &Value) -> bool {
    value.is_object()
}

/// `ref` resolved against `base`. URNs and other bases a URL parser rejects take fragment-only references.
pub fn resolve_uri(r#ref: &str, base: &str) -> String {
    match url::Url::parse(base).and_then(|b| b.join(r#ref)) {
        Ok(url) => url.to_string(),
        Err(_) => {
            if r#ref.starts_with('#') {
                format!("{}{ref}", document_of(base))
            } else {
                r#ref.to_string()
            }
        }
    }
}

/// `uri` without its fragment.
pub fn document_of(uri: &str) -> &str {
    match uri.find('#') {
        Some(hash) => &uri[..hash],
        None => uri,
    }
}

/// `decodeURIComponent`: percent escapes decoded as UTF-8. An escape without two hex digits, or escapes that are no
/// UTF-8, throw `URIError: URI malformed`.
fn decode_uri_component(s: &str) -> Result<String, CompileError> {
    let malformed = || CompileError::Invalid("URI malformed".to_string());
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            // Copy up to the next escape; `%` is ASCII, so the slice ends on a char boundary.
            let end = s[i..].find('%').map_or(s.len(), |n| i + n);
            out.push_str(&s[i..end]);
            i = end;
            continue;
        }
        // A run of escapes decodes as one UTF-8 sequence, as decodeURIComponent reads a lead byte's continuations.
        let mut run = Vec::new();
        while i < bytes.len() && bytes[i] == b'%' {
            let hex = s
                .get(i + 1..i + 3)
                .filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or_else(malformed)?;
            run.push(u8::from_str_radix(hex, 16).map_err(|_| malformed())?);
            i += 3;
        }
        out.push_str(std::str::from_utf8(&run).map_err(|_| malformed())?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_against_the_default_base_and_urns() {
        assert_eq!(
            resolve_uri("#/$defs/a", DEFAULT_BASE),
            "https://json-schema.invalid/root.json#/$defs/a"
        );
        assert_eq!(
            resolve_uri("other.json", DEFAULT_BASE),
            "https://json-schema.invalid/other.json"
        );
        assert_eq!(document_of("urn:x#y"), "urn:x");
    }

    #[test]
    fn decodes_uri_components_as_javascript_does() {
        assert_eq!(
            decode_uri_component("/$defs/a%20b%C3%A9").unwrap(),
            "/$defs/a b\u{e9}"
        );
        assert_eq!(decode_uri_component("caf\u{e9}%2F").unwrap(), "caf\u{e9}/");
        for malformed in [
            "a%",
            "a%2",
            "%zz",
            "%C3",
            "%C3x",
            "%C3%28",
            "%ED%A0%80",
            "%C0%AF",
            "%80",
        ] {
            assert_eq!(
                decode_uri_component(malformed).unwrap_err().to_string(),
                "URI malformed",
                "{malformed}"
            );
        }
    }
}
