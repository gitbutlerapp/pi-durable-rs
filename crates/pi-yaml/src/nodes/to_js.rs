//! Port of yaml 2.9.0 dist/nodes/toJS.js and the `toJSON` methods it calls: `Scalar`, `YAMLMap`, `YAMLSeq`,
//! `Pair`, `Alias` (with `getAliasCount` and the `maxAliasCount` limit), `YAMLSet`, `YAMLOMap`, and
//! dist/nodes/addPairToJSMap.js with the merge of dist/schema/yaml-1.1/merge.js. `Document.toJS` is
//! [`document_to_js`].
//!
//! `YAML.parse` calls `toJS` with `keep: true` (scalars keep their `Date` and `Buffer` values) and `mapAsMap: false`.
//! Where JavaScript throws, these functions return the error, which `YAML.parse` throws as it is.
//!
//! Objects go into the context's [`Heap`] (see value.rs). As upstream's `ctx.onCreate`, an anchored collection is
//! the anchor's result as soon as it is created, so an alias inside it refers to it and makes a cycle. A scalar
//! keeps its `Date` or `Buffer` object (`keep: true` returns `this.value`), so every conversion of one scalar node
//! gives the same object.
//!
//! Deviations from upstream:
//! - `Alias.resolve` scans the document's alias and anchor nodes for every alias, and `getAliasCount` visits the
//!   whole document for every alias it meets. Here the target of every alias is computed once, in one pass, which
//!   gives the same targets, and the alias count of a subtree without aliases, which never changes, once.
//! - Merges recurse without a limit upstream, until the call stack runs out: a map that merges itself (`&a {!!merge
//!   <<: *a}`) throws `RangeError: Maximum call stack size exceeded`. Here more than [`MAX_MERGE_DEPTH`] nested
//!   merges throw that error. Node 24 merged a chain of 3,000 maps, each merging the one before, without running
//!   out of stack (the chain took 77 seconds there).

use std::collections::HashMap;

use indexmap::IndexMap;

use super::node::{MapClass, NodeId, NodeKind, Pair, ScalarValue, SeqClass, SeqItem};
use crate::doc::document::Document;
use crate::errors::YamlError;
use crate::value::{Heap, Object, ObjectId, Parsed, Value};

/// The deepest nesting of merges, each converting a merge source that holds the next merge, before `toJS` throws
/// "Maximum call stack size exceeded".
pub const MAX_MERGE_DEPTH: usize = 10_000;

/// `{ aliasCount, count, res }` of `ctx.anchors`.
struct AnchorData {
    alias_count: f64,
    count: f64,
    /// `None` while the node is being built and its object is not created yet.
    res: Option<Value>,
}

/// The `ctx` of `Document.toJS`.
pub struct ToJsContext<'a> {
    pub doc: &'a Document,
    pub heap: Heap,
    anchors: HashMap<NodeId, AnchorData>,
    /// The anchor names of the nodes in `anchors`, in insertion order, for stringifying collection keys.
    anchor_order: Vec<NodeId>,
    max_alias_count: f64,
    /// `ctx.onCreate`: the anchored node whose result is the next object created.
    on_create: Option<NodeId>,
    /// What `Alias.resolve` gives for every alias node, computed on first use.
    alias_targets: Option<HashMap<NodeId, Option<NodeId>>>,
    /// `getAliasCount` of the nodes whose subtree holds no alias.
    fixed_alias_counts: HashMap<NodeId, f64>,
    /// The `Date` and `Buffer` objects of scalar nodes.
    scalar_objects: HashMap<NodeId, ObjectId>,
    /// How many merges enclose the one being converted.
    merge_depth: usize,
}

/// `doc.toJS({ maxAliasCount: 100 })`.
pub fn document_to_js(doc: &Document) -> Result<Parsed, YamlError> {
    let mut ctx = ToJsContext {
        doc,
        heap: Heap::default(),
        anchors: HashMap::new(),
        anchor_order: Vec::new(),
        max_alias_count: 100.0,
        on_create: None,
        alias_targets: None,
        fixed_alias_counts: HashMap::new(),
        scalar_objects: HashMap::new(),
        merge_depth: 0,
    };
    let value = match doc.contents {
        Some(contents) => to_js(&mut ctx, contents)?,
        None => Value::Null,
    };
    Ok(Parsed {
        heap: ctx.heap,
        value,
    })
}

impl ToJsContext<'_> {
    /// The anchor names of the nodes converted so far (`ctx.anchors.keys()`), for `stringifyKey`.
    pub fn anchor_names(&self) -> Vec<String> {
        self.anchor_order
            .iter()
            .filter_map(|id| self.doc.nodes.get(*id).anchor.clone())
            .collect()
    }

    /// Puts a new object on the heap; it is the result of a pending anchor (`ctx.onCreate(obj)`).
    fn create(&mut self, object: Object) -> ObjectId {
        let id = self.heap.alloc(object);
        if let Some(anchor) = self.on_create.take()
            && let Some(data) = self.anchors.get_mut(&anchor)
        {
            data.res = Some(Value::Object(id));
        }
        id
    }
}

/// Recursively convert a node to native JavaScript (`toJS(value, arg, ctx)` for a node).
pub fn to_js(ctx: &mut ToJsContext<'_>, id: NodeId) -> Result<Value, YamlError> {
    crate::with_stack(|| to_js_node(ctx, id))
}

fn to_js_node(ctx: &mut ToJsContext<'_>, id: NodeId) -> Result<Value, YamlError> {
    let node = ctx.doc.nodes.get(id);
    if !node.has_anchor() {
        return to_json(ctx, id);
    }
    if !ctx.anchors.contains_key(&id) {
        ctx.anchor_order.push(id);
    }
    ctx.anchors.insert(
        id,
        AnchorData {
            alias_count: 0.0,
            count: 1.0,
            res: None,
        },
    );
    ctx.on_create = Some(id);
    let res = to_json(ctx, id)?;
    if let Some(anchor) = ctx.on_create.take()
        && let Some(data) = ctx.anchors.get_mut(&anchor)
    {
        data.res = Some(res.clone());
    }
    Ok(res)
}

fn to_js_opt(ctx: &mut ToJsContext<'_>, id: Option<NodeId>) -> Result<Value, YamlError> {
    match id {
        Some(id) => to_js(ctx, id),
        None => Ok(Value::Null),
    }
}

/// `node.toJSON(arg, ctx)`.
fn to_json(ctx: &mut ToJsContext<'_>, id: NodeId) -> Result<Value, YamlError> {
    let doc = ctx.doc;
    match &doc.nodes.get(id).kind {
        NodeKind::Scalar(scalar) => Ok(scalar_to_js(ctx, id, &scalar.value)),
        NodeKind::Map { class, items, .. } => {
            let object = ctx.create(match class {
                MapClass::YamlMap => Object::Plain(IndexMap::new()),
                MapClass::YamlSet => Object::Set(Vec::new()),
            });
            for pair in items {
                add_pair_to_js_map(ctx, object, pair)?;
            }
            Ok(Value::Object(object))
        }
        NodeKind::Seq { class, items, .. } => match class {
            SeqClass::YamlSeq => {
                let seq = ctx.create(Object::Array(Vec::with_capacity(items.len())));
                for item in items {
                    let value = match item {
                        SeqItem::Node(item) => to_js(ctx, *item)?,
                        SeqItem::Pair(pair) => {
                            // Pair.toJSON: a plain object with the pair.
                            let map = ctx.heap.alloc(Object::Plain(IndexMap::new()));
                            add_pair_to_js_map(ctx, map, pair)?;
                            Value::Object(map)
                        }
                    };
                    let Object::Array(seq) = ctx.heap.get_mut(seq) else {
                        unreachable!("an array")
                    };
                    seq.push(value);
                }
                Ok(Value::Object(seq))
            }
            SeqClass::YamlOMap => {
                let map = ctx.create(Object::Map(Vec::new()));
                for item in items {
                    let (key, value) = match item {
                        SeqItem::Pair(pair) => {
                            let key = to_js_opt(ctx, pair.key)?;
                            let value = to_js_opt(ctx, pair.value)?;
                            (key, value)
                        }
                        SeqItem::Node(node) => (to_js(ctx, *node)?, Value::Null),
                    };
                    let Object::Map(entries) = ctx.heap.get_mut(map) else {
                        unreachable!("a map")
                    };
                    if entries.iter().any(|(k, _)| same_value_zero(k, &key)) {
                        return Err(YamlError::thrown(
                            "Error",
                            "Ordered maps must not include duplicate keys",
                        ));
                    }
                    entries.push((key, value));
                }
                Ok(Value::Object(map))
            }
        },
        NodeKind::Alias(source) => alias_to_json(ctx, id, source),
    }
}

/// `Scalar.toJSON` with `keep: true`: the scalar's value, the same `Date` or `Buffer` object every time.
fn scalar_to_js(ctx: &mut ToJsContext<'_>, id: NodeId, value: &ScalarValue) -> Value {
    let object = match value {
        ScalarValue::Null => return Value::Null,
        ScalarValue::Bool(b) => return Value::Bool(*b),
        ScalarValue::Number(n) => return Value::Number(*n),
        ScalarValue::String(s) => return Value::String(s.clone()),
        ScalarValue::Merge => return Value::Symbol("<<".to_owned()),
        ScalarValue::Date(ms) => Object::Date(*ms),
        ScalarValue::Buffer(bytes) => Object::Buffer(bytes.clone()),
    };
    if let Some(&object) = ctx.scalar_objects.get(&id) {
        return Value::Object(object);
    }
    let object = ctx.heap.alloc(object);
    ctx.scalar_objects.insert(id, object);
    Value::Object(object)
}

/// `String(value)` of a scalar value.
pub fn scalar_value_to_string(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Null => "null".to_owned(),
        ScalarValue::Bool(b) => b.to_string(),
        ScalarValue::Number(n) => pi_js::number_to_string(*n),
        ScalarValue::String(s) => s.clone(),
        ScalarValue::Merge => "Symbol(<<)".to_owned(),
        ScalarValue::Date(ms) => date_to_string(*ms),
        ScalarValue::Buffer(bytes) => String::from_utf8_lossy(bytes).into_owned(),
    }
}

// ------------------------------------------------------------------------------------------------------------
// Alias.js
// ------------------------------------------------------------------------------------------------------------

/// `Alias.resolve(doc, ctx)`: the last node with this anchor before the alias.
fn alias_resolve(ctx: &mut ToJsContext<'_>, alias: NodeId) -> Option<NodeId> {
    let doc = ctx.doc;
    let targets = ctx.alias_targets.get_or_insert_with(|| {
        // One pass over the nodes in `visit` order, remembering the last node of every anchor name.
        let mut last: HashMap<&str, NodeId> = HashMap::new();
        let mut targets = HashMap::new();
        for node in doc.nodes.alias_and_anchor_nodes(doc.contents) {
            let n = doc.nodes.get(node);
            if let NodeKind::Alias(source) = &n.kind {
                targets.insert(node, last.get(source.as_str()).copied());
            }
            if let Some(anchor) = n.anchor.as_deref() {
                last.insert(anchor, node);
            }
        }
        targets
    });
    targets.get(&alias).copied().flatten()
}

fn alias_to_json(
    ctx: &mut ToJsContext<'_>,
    alias: NodeId,
    source: &str,
) -> Result<Value, YamlError> {
    let Some(target) = alias_resolve(ctx, alias) else {
        return Err(YamlError::thrown(
            "ReferenceError",
            format!("Unresolved alias (the anchor must be set before the alias): {source}"),
        ));
    };
    if !ctx.anchors.contains_key(&target) {
        to_js(ctx, target)?;
    }
    if ctx.anchors[&target].res.is_none() {
        return Err(YamlError::thrown(
            "ReferenceError",
            "This should not happen: Alias anchor was not resolved?",
        ));
    }
    if ctx.max_alias_count >= 0.0 {
        let alias_count = match ctx.anchors.get(&target) {
            Some(data) if data.alias_count == 0.0 => Some(get_alias_count(ctx, Some(target))),
            _ => None,
        };
        let max = ctx.max_alias_count;
        let data = ctx.anchors.get_mut(&target).expect("anchor converted");
        data.count += 1.0;
        if let Some(alias_count) = alias_count {
            data.alias_count = alias_count;
        }
        if data.count * data.alias_count > max {
            return Err(YamlError::thrown(
                "ReferenceError",
                "Excessive alias count indicates a resource exhaustion attack",
            ));
        }
    }
    Ok(ctx.anchors[&target].res.clone().expect("checked above"))
}

#[cfg(test)]
thread_local! {
    /// The nodes `getAliasCount` visited on this thread, cached counts not included.
    pub(crate) static ALIAS_COUNT_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// `getAliasCount(doc, node, anchors)`.
fn get_alias_count(ctx: &mut ToJsContext<'_>, node: Option<NodeId>) -> f64 {
    alias_count(ctx, node).0
}

/// `getAliasCount` and whether the subtree holds an alias. The count of a subtree without aliases never changes
/// (1 for a scalar, the largest of its items for a collection), so it is computed once.
fn alias_count(ctx: &mut ToJsContext<'_>, node: Option<NodeId>) -> (f64, bool) {
    crate::with_stack(|| alias_count_of(ctx, node))
}

fn alias_count_of(ctx: &mut ToJsContext<'_>, node: Option<NodeId>) -> (f64, bool) {
    let Some(node) = node else {
        return (1.0, false);
    };
    if let Some(&count) = ctx.fixed_alias_counts.get(&node) {
        return (count, false);
    }
    #[cfg(test)]
    ALIAS_COUNT_VISITS.with(|visits| visits.set(visits.get() + 1));
    let doc = ctx.doc;
    let (count, has_alias) = match &doc.nodes.get(node).kind {
        NodeKind::Alias(_) => {
            let target = alias_resolve(ctx, node);
            let count = match target.and_then(|target| ctx.anchors.get(&target)) {
                Some(anchor) => anchor.count * anchor.alias_count,
                None => 0.0,
            };
            (count, true)
        }
        NodeKind::Map { items, .. } => {
            let mut out = (0.0, false);
            for pair in items {
                let (count, has_alias) = pair_alias_count(ctx, pair);
                out = (f64::max(out.0, count), out.1 || has_alias);
            }
            out
        }
        NodeKind::Seq { items, .. } => {
            let mut out = (0.0, false);
            for item in items {
                let (count, has_alias) = match item {
                    SeqItem::Node(item) => alias_count(ctx, Some(*item)),
                    SeqItem::Pair(pair) => pair_alias_count(ctx, pair),
                };
                out = (f64::max(out.0, count), out.1 || has_alias);
            }
            out
        }
        NodeKind::Scalar(_) => (1.0, false),
    };
    if !has_alias {
        ctx.fixed_alias_counts.insert(node, count);
    }
    (count, has_alias)
}

fn pair_alias_count(ctx: &mut ToJsContext<'_>, pair: &Pair) -> (f64, bool) {
    let (kc, ka) = alias_count(ctx, pair.key);
    let (vc, va) = alias_count(ctx, pair.value);
    (kc.max(vc), ka || va)
}

// ------------------------------------------------------------------------------------------------------------
// addPairToJSMap.js and merge.js
// ------------------------------------------------------------------------------------------------------------

/// `addPairToJSMap(ctx, map, pair)`; `map` is a plain object, a `Map` or a `Set`.
fn add_pair_to_js_map(
    ctx: &mut ToJsContext<'_>,
    map: ObjectId,
    pair: &Pair,
) -> Result<(), YamlError> {
    let doc = ctx.doc;
    let is_merge = pair.key.is_some_and(|key| {
        doc.nodes
            .get(key)
            .scalar()
            .is_some_and(|scalar| scalar.value == ScalarValue::Merge)
    });
    if is_merge {
        return add_merge_to_js_map(ctx, map, pair.value);
    }
    let js_key = to_js_opt(ctx, pair.key)?;
    match ctx.heap.get(map) {
        Object::Map(_) => {
            let value = to_js_opt(ctx, pair.value)?;
            let Object::Map(entries) = ctx.heap.get_mut(map) else {
                unreachable!("a map")
            };
            match entries
                .iter_mut()
                .find(|(k, _)| same_value_zero(k, &js_key))
            {
                Some(entry) => entry.1 = value,
                None => entries.push((js_key, value)),
            }
        }
        Object::Set(_) => {
            let Object::Set(set) = ctx.heap.get_mut(map) else {
                unreachable!("a set")
            };
            if !set.iter().any(|v| same_value_zero(v, &js_key)) {
                set.push(js_key);
            }
        }
        _ => {
            let string_key = stringify_key(ctx, pair.key, &js_key)?;
            let value = to_js_opt(ctx, pair.value)?;
            let Object::Plain(object) = ctx.heap.get_mut(map) else {
                unreachable!("a plain object")
            };
            object.insert(string_key, value);
        }
    }
    Ok(())
}

fn stringify_key(
    ctx: &ToJsContext<'_>,
    key: Option<NodeId>,
    js_key: &Value,
) -> Result<String, YamlError> {
    match js_key {
        Value::Null => Ok(String::new()),
        Value::Object(_) => match key {
            Some(key) => crate::stringify::stringify::stringify_key_node(ctx, key),
            None => Ok(pi_js::stringify(
                &crate::value::to_json(&ctx.heap, js_key)
                    .map_err(|message| YamlError::thrown("TypeError", message))?
                    .unwrap_or(serde_json::Value::Null),
            )),
        },
        _ => Ok(js_to_string(&ctx.heap, js_key)),
    }
}

fn add_merge_to_js_map(
    ctx: &mut ToJsContext<'_>,
    map: ObjectId,
    value: Option<NodeId>,
) -> Result<(), YamlError> {
    let source = resolve_alias_value(ctx, value);
    let items: Vec<Option<NodeId>> = match source.map(|source| &ctx.doc.nodes.get(source).kind) {
        Some(NodeKind::Seq { items, .. }) => items
            .iter()
            .map(|item| match item {
                SeqItem::Node(node) => Some(*node),
                // A pair is not a map: mergeValue throws.
                SeqItem::Pair(_) => None,
            })
            .collect(),
        _ => vec![source],
    };
    for item in items {
        merge_value(ctx, map, item)?;
    }
    Ok(())
}

fn merge_value(
    ctx: &mut ToJsContext<'_>,
    map: ObjectId,
    value: Option<NodeId>,
) -> Result<(), YamlError> {
    if ctx.merge_depth >= MAX_MERGE_DEPTH {
        return Err(YamlError::thrown(
            "RangeError",
            "Maximum call stack size exceeded",
        ));
    }
    ctx.merge_depth += 1;
    let merged = crate::with_stack(|| merge_value_into(ctx, map, value));
    ctx.merge_depth -= 1;
    merged
}

fn merge_value_into(
    ctx: &mut ToJsContext<'_>,
    map: ObjectId,
    value: Option<NodeId>,
) -> Result<(), YamlError> {
    let source = resolve_alias_value(ctx, value);
    let Some(source) = source.filter(|source| ctx.doc.nodes.get(*source).is_map()) else {
        return Err(YamlError::thrown(
            "Error",
            "Merge sources must be maps or map aliases",
        ));
    };
    // source.toJSON(null, ctx, Map)
    let src_map = ctx.create(Object::Map(Vec::new()));
    for pair in ctx.doc.nodes.map_items(source) {
        add_pair_to_js_map(ctx, src_map, pair)?;
    }
    let Object::Map(src_entries) = ctx.heap.get(src_map) else {
        unreachable!("a map")
    };
    for (key, value) in src_entries.clone() {
        match ctx.heap.get(map) {
            Object::Map(_) => {
                let Object::Map(entries) = ctx.heap.get_mut(map) else {
                    unreachable!("a map")
                };
                if !entries.iter().any(|(k, _)| same_value_zero(k, &key)) {
                    entries.push((key, value));
                }
            }
            Object::Set(_) => {
                let Object::Set(set) = ctx.heap.get_mut(map) else {
                    unreachable!("a set")
                };
                if !set.iter().any(|v| same_value_zero(v, &key)) {
                    set.push(key);
                }
            }
            _ => {
                // A symbol key defines a symbol property, which no caller reads and `Object.keys` leaves out.
                if matches!(key, Value::Symbol(_)) {
                    continue;
                }
                let key = to_property_key(&ctx.heap, &key)?;
                let Object::Plain(object) = ctx.heap.get_mut(map) else {
                    unreachable!("a plain object")
                };
                if !object.contains_key(&key) {
                    object.insert(key, value);
                }
            }
        }
    }
    Ok(())
}

fn resolve_alias_value(ctx: &mut ToJsContext<'_>, value: Option<NodeId>) -> Option<NodeId> {
    let value = value?;
    match &ctx.doc.nodes.get(value).kind {
        NodeKind::Alias(_) => alias_resolve(ctx, value),
        _ => Some(value),
    }
}

/// SameValueZero: objects compare by identity.
fn same_value_zero(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => a == b || (a.is_nan() && b.is_nan()),
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Object(a), Value::Object(b)) => a == b,
        _ => false,
    }
}

/// `ToPropertyKey(value)` for a value that is not a symbol: `ToString`, which throws for a symbol inside an array.
fn to_property_key(heap: &Heap, value: &Value) -> Result<String, YamlError> {
    let mut joining = Vec::new();
    property_key(heap, value, &mut joining)
}

fn property_key(
    heap: &Heap,
    value: &Value,
    joining: &mut Vec<ObjectId>,
) -> Result<String, YamlError> {
    crate::with_stack(|| match value {
        Value::Symbol(_) => Err(YamlError::thrown(
            "TypeError",
            "Cannot convert a Symbol value to a string",
        )),
        Value::Object(id) => match heap.get(*id) {
            Object::Array(items) => {
                // Array.prototype.join gives "" for an array it is already joining.
                if joining.contains(id) {
                    return Ok(String::new());
                }
                joining.push(*id);
                let mut parts = Vec::with_capacity(items.len());
                for item in items {
                    match item {
                        Value::Null => parts.push(String::new()),
                        item => match property_key(heap, item, joining) {
                            Ok(part) => parts.push(part),
                            Err(error) => {
                                joining.pop();
                                return Err(error);
                            }
                        },
                    }
                }
                joining.pop();
                Ok(parts.join(","))
            }
            _ => Ok(js_to_string(heap, value)),
        },
        value => Ok(js_to_string(heap, value)),
    })
}

/// `String(value)`.
pub fn js_to_string(heap: &Heap, value: &Value) -> String {
    let mut joining = Vec::new();
    to_string(heap, value, &mut joining)
}

fn to_string(heap: &Heap, value: &Value, joining: &mut Vec<ObjectId>) -> String {
    crate::with_stack(|| match value {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => pi_js::number_to_string(*n),
        Value::String(s) => s.clone(),
        Value::Symbol(description) => format!("Symbol({description})"),
        Value::Object(id) => match heap.get(*id) {
            Object::Array(items) => {
                if joining.contains(id) {
                    return String::new();
                }
                joining.push(*id);
                let joined = items
                    .iter()
                    .map(|item| match item {
                        Value::Null => String::new(),
                        item => to_string(heap, item, joining),
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                joining.pop();
                joined
            }
            Object::Plain(_) => "[object Object]".to_owned(),
            Object::Map(_) => "[object Map]".to_owned(),
            Object::Set(_) => "[object Set]".to_owned(),
            Object::Date(ms) => date_to_string(*ms),
            Object::Buffer(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        },
    })
}

/// `Date.prototype.toString` in UTC. JavaScript uses the local time zone; the port assumes UTC.
fn date_to_string(ms: f64) -> String {
    let Some(iso) = crate::value::date_to_iso_string(ms) else {
        return "Invalid Date".to_owned();
    };
    let days = (ms / 86_400_000.0).floor() as i64;
    let weekday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][days.rem_euclid(7) as usize];
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    // iso: YYYY-MM-DDTHH:MM:SS.sssZ, possibly with a six-digit signed year.
    let (date, time) = iso.split_once('T').expect("ISO date");
    let mut parts = date.rsplitn(3, '-');
    let day = parts.next().unwrap_or("01");
    let month: usize = parts.next().and_then(|m| m.parse().ok()).unwrap_or(1);
    let year = parts.next().unwrap_or("1970");
    let year = match year.strip_prefix('+') {
        Some(y) => y.trim_start_matches('0').to_owned(),
        None => year.to_owned(),
    };
    format!(
        "{weekday} {} {day} {year} {} GMT+0000 (Coordinated Universal Time)",
        months[month - 1],
        &time[..8]
    )
}
