//! Port of yaml 2.9.0 dist/nodes/toJS.js and the `toJSON` methods it calls: `Scalar`, `YAMLMap`, `YAMLSeq`,
//! `Pair`, `Alias` (with `getAliasCount` and the `maxAliasCount` limit), `YAMLSet`, `YAMLOMap`, and
//! dist/nodes/addPairToJSMap.js with the merge of dist/schema/yaml-1.1/merge.js. `Document.toJS` is
//! [`document_to_js`].
//!
//! `YAML.parse` calls `toJS` with `keep: true` (scalars keep their `Date` and `Buffer` values) and `mapAsMap: false`.
//! Where JavaScript throws, these functions return the error, which `YAML.parse` throws as it is.

use std::collections::HashMap;

use indexmap::IndexMap;

use super::node::{MapClass, NodeId, NodeKind, Pair, ScalarValue, SeqClass, SeqItem};
use crate::doc::document::Document;
use crate::errors::YamlError;
use crate::value::Value;

/// `{ aliasCount, count, res }` of `ctx.anchors`.
struct AnchorData {
    alias_count: f64,
    count: f64,
    /// `None` while the node is being built.
    res: Option<Value>,
}

/// The `ctx` of `Document.toJS`.
pub struct ToJsContext<'a> {
    pub doc: &'a Document,
    anchors: HashMap<NodeId, AnchorData>,
    /// The anchor names of the nodes in `anchors`, in insertion order, for stringifying collection keys.
    anchor_order: Vec<NodeId>,
    max_alias_count: f64,
    alias_resolve_cache: Option<Vec<NodeId>>,
}

/// `doc.toJS({ maxAliasCount: 100 })`.
pub fn document_to_js(doc: &Document) -> Result<Value, YamlError> {
    let mut ctx = ToJsContext {
        doc,
        anchors: HashMap::new(),
        anchor_order: Vec::new(),
        max_alias_count: 100.0,
        alias_resolve_cache: None,
    };
    match doc.contents {
        Some(contents) => to_js(&mut ctx, contents),
        None => Ok(Value::Null),
    }
}

impl ToJsContext<'_> {
    /// The anchor names of the nodes converted so far (`ctx.anchors.keys()`), for `stringifyKey`.
    pub fn anchor_names(&self) -> Vec<String> {
        self.anchor_order
            .iter()
            .filter_map(|id| self.doc.nodes.get(*id).anchor.clone())
            .collect()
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
    let res = to_json(ctx, id)?;
    if let Some(data) = ctx.anchors.get_mut(&id) {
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
        NodeKind::Scalar(scalar) => Ok(scalar_value_to_js(&scalar.value)),
        NodeKind::Map { class, items, .. } => match class {
            MapClass::YamlMap => {
                let mut map = JsMap::Object(IndexMap::new());
                for pair in items {
                    add_pair_to_js_map(ctx, &mut map, pair)?;
                }
                Ok(map.into_value())
            }
            MapClass::YamlSet => {
                let mut map = JsMap::Set(Vec::new());
                for pair in items {
                    add_pair_to_js_map(ctx, &mut map, pair)?;
                }
                Ok(map.into_value())
            }
        },
        NodeKind::Seq { class, items, .. } => match class {
            SeqClass::YamlSeq => {
                let mut seq = Vec::with_capacity(items.len());
                for item in items {
                    seq.push(match item {
                        SeqItem::Node(item) => to_js(ctx, *item)?,
                        SeqItem::Pair(pair) => {
                            let mut map = JsMap::Object(IndexMap::new());
                            add_pair_to_js_map(ctx, &mut map, pair)?;
                            map.into_value()
                        }
                    });
                }
                Ok(Value::Array(seq))
            }
            SeqClass::YamlOMap => {
                let mut map: Vec<(Value, Value)> = Vec::new();
                for item in items {
                    let (key, value) = match item {
                        SeqItem::Pair(pair) => {
                            let key = to_js_opt(ctx, pair.key)?;
                            let value = to_js_opt(ctx, pair.value)?;
                            (key, value)
                        }
                        SeqItem::Node(node) => (to_js(ctx, *node)?, Value::Null),
                    };
                    if map.iter().any(|(k, _)| same_value_zero(k, &key)) {
                        return Err(YamlError::thrown(
                            "Error",
                            "Ordered maps must not include duplicate keys",
                        ));
                    }
                    map.push((key, value));
                }
                Ok(Value::Map(map))
            }
        },
        NodeKind::Alias(source) => alias_to_json(ctx, id, source),
    }
}

pub fn scalar_value_to_js(value: &ScalarValue) -> Value {
    match value {
        ScalarValue::Null => Value::Null,
        ScalarValue::Bool(b) => Value::Bool(*b),
        ScalarValue::Number(n) => Value::Number(*n),
        ScalarValue::String(s) => Value::String(s.clone()),
        ScalarValue::Date(ms) => Value::Date(*ms),
        ScalarValue::Buffer(bytes) => Value::Buffer(bytes.clone()),
        ScalarValue::Merge => Value::Symbol("<<".to_owned()),
    }
}

/// `String(value)` of a scalar value.
pub fn scalar_value_to_string(value: &ScalarValue) -> String {
    js_to_string(&scalar_value_to_js(value))
}

// ------------------------------------------------------------------------------------------------------------
// Alias.js
// ------------------------------------------------------------------------------------------------------------

/// `Alias.resolve(doc, ctx)`: the last node with this anchor before the alias.
fn alias_resolve(ctx: &mut ToJsContext<'_>, alias: NodeId, source: &str) -> Option<NodeId> {
    let doc = ctx.doc;
    let nodes = ctx
        .alias_resolve_cache
        .get_or_insert_with(|| doc.nodes.alias_and_anchor_nodes(doc.contents));
    resolve_in(doc, nodes, alias, source)
}

fn resolve_in(doc: &Document, nodes: &[NodeId], alias: NodeId, source: &str) -> Option<NodeId> {
    let mut found = None;
    for &node in nodes {
        if node == alias {
            break;
        }
        if doc.nodes.get(node).anchor.as_deref() == Some(source) {
            found = Some(node);
        }
    }
    found
}

fn alias_to_json(
    ctx: &mut ToJsContext<'_>,
    alias: NodeId,
    source: &str,
) -> Result<Value, YamlError> {
    let Some(target) = alias_resolve(ctx, alias, source) else {
        return Err(YamlError::thrown(
            "ReferenceError",
            format!("Unresolved alias (the anchor must be set before the alias): {source}"),
        ));
    };
    if !ctx.anchors.contains_key(&target) {
        to_js(ctx, target)?;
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
    // A collection that contains its own alias is still being built: JavaScript returns the unfinished object, the
    // port an empty one of its type.
    Ok(match &ctx.anchors[&target].res {
        Some(res) => res.clone(),
        None => match &ctx.doc.nodes.get(target).kind {
            NodeKind::Map {
                class: MapClass::YamlSet,
                ..
            } => Value::Set(Vec::new()),
            NodeKind::Map { .. } => Value::Object(IndexMap::new()),
            NodeKind::Seq {
                class: SeqClass::YamlOMap,
                ..
            } => Value::Map(Vec::new()),
            _ => Value::Array(Vec::new()),
        },
    })
}

/// `getAliasCount(doc, node, anchors)`.
fn get_alias_count(ctx: &ToJsContext<'_>, node: Option<NodeId>) -> f64 {
    crate::with_stack(|| alias_count_of(ctx, node))
}

fn alias_count_of(ctx: &ToJsContext<'_>, node: Option<NodeId>) -> f64 {
    let Some(node) = node else {
        return 1.0;
    };
    let doc = ctx.doc;
    match &doc.nodes.get(node).kind {
        NodeKind::Alias(source) => {
            let nodes = doc.nodes.alias_and_anchor_nodes(doc.contents);
            let target = resolve_in(doc, &nodes, node, source);
            match target.and_then(|target| ctx.anchors.get(&target)) {
                Some(anchor) => anchor.count * anchor.alias_count,
                None => 0.0,
            }
        }
        NodeKind::Map { items, .. } => items
            .iter()
            .map(|pair| get_pair_alias_count(ctx, pair))
            .fold(0.0, f64::max),
        NodeKind::Seq { items, .. } => items
            .iter()
            .map(|item| match item {
                SeqItem::Node(item) => get_alias_count(ctx, Some(*item)),
                SeqItem::Pair(pair) => get_pair_alias_count(ctx, pair),
            })
            .fold(0.0, f64::max),
        NodeKind::Scalar(_) => 1.0,
    }
}

fn get_pair_alias_count(ctx: &ToJsContext<'_>, pair: &Pair) -> f64 {
    let kc = get_alias_count(ctx, pair.key);
    let vc = get_alias_count(ctx, pair.value);
    kc.max(vc)
}

// ------------------------------------------------------------------------------------------------------------
// addPairToJSMap.js and merge.js
// ------------------------------------------------------------------------------------------------------------

/// The `map` argument of `addPairToJSMap`: a plain object, a `Map` or a `Set`.
enum JsMap {
    Object(IndexMap<String, Value>),
    Map(Vec<(Value, Value)>),
    Set(Vec<Value>),
}

impl JsMap {
    fn into_value(self) -> Value {
        match self {
            JsMap::Object(map) => Value::Object(map),
            JsMap::Map(map) => Value::Map(map),
            JsMap::Set(set) => Value::Set(set),
        }
    }
}

fn add_pair_to_js_map(
    ctx: &mut ToJsContext<'_>,
    map: &mut JsMap,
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
    match map {
        JsMap::Map(entries) => {
            let value = to_js_opt(ctx, pair.value)?;
            match entries
                .iter_mut()
                .find(|(k, _)| same_value_zero(k, &js_key))
            {
                Some(entry) => entry.1 = value,
                None => entries.push((js_key, value)),
            }
        }
        JsMap::Set(set) => {
            if !set.iter().any(|v| same_value_zero(v, &js_key)) {
                set.push(js_key);
            }
        }
        JsMap::Object(object) => {
            let string_key = stringify_key(ctx, pair.key, &js_key)?;
            let value = to_js_opt(ctx, pair.value)?;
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
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Symbol(_) => {
            Ok(js_to_string(js_key))
        }
        _ => match key {
            Some(key) => crate::stringify::stringify::stringify_key_node(ctx, key),
            None => Ok(pi_js::stringify(
                &js_key.to_json().unwrap_or(serde_json::Value::Null),
            )),
        },
    }
}

fn add_merge_to_js_map(
    ctx: &mut ToJsContext<'_>,
    map: &mut JsMap,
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
    map: &mut JsMap,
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
    let mut src_map = JsMap::Map(Vec::new());
    for pair in ctx.doc.nodes.map_items(source) {
        add_pair_to_js_map(ctx, &mut src_map, pair)?;
    }
    let JsMap::Map(src_map) = src_map else {
        unreachable!()
    };
    for (key, value) in src_map {
        match map {
            JsMap::Map(entries) => {
                if !entries.iter().any(|(k, _)| same_value_zero(k, &key)) {
                    entries.push((key, value));
                }
            }
            JsMap::Set(set) => {
                if !set.iter().any(|v| same_value_zero(v, &key)) {
                    set.push(key);
                }
            }
            JsMap::Object(object) => {
                if matches!(key, Value::Symbol(_)) {
                    continue;
                }
                let key = to_property_key(&key)?;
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
        NodeKind::Alias(source) => {
            let source = source.clone();
            alias_resolve(ctx, value, &source)
        }
        _ => Some(value),
    }
}

/// SameValueZero. Objects compare by identity in JavaScript; every alias here holds a copy, so two objects are
/// never the same.
fn same_value_zero(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => a == b || (a.is_nan() && b.is_nan()),
        (Value::String(a), Value::String(b)) => a == b,
        _ => false,
    }
}

/// `ToPropertyKey(value)` for a value that is not a symbol: `ToString`, which throws for a symbol inside an array.
fn to_property_key(value: &Value) -> Result<String, YamlError> {
    match value {
        Value::Symbol(_) => Err(YamlError::thrown(
            "TypeError",
            "Cannot convert a Symbol value to a string",
        )),
        Value::Array(items) => {
            let mut parts = Vec::with_capacity(items.len());
            for item in items {
                parts.push(match item {
                    Value::Null => String::new(),
                    item => to_property_key(item)?,
                });
            }
            Ok(parts.join(","))
        }
        value => Ok(js_to_string(value)),
    }
}

/// `String(value)`.
pub fn js_to_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => pi_js::number_to_string(*n),
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                item => js_to_string(item),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
        Value::Map(_) => "[object Map]".to_owned(),
        Value::Set(_) => "[object Set]".to_owned(),
        Value::Date(ms) => date_to_string(*ms),
        Value::Buffer(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Value::Symbol(description) => format!("Symbol({description})"),
    }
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
