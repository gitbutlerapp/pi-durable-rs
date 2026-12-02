//! Port of yaml 2.9.0 dist/compose/util-map-includes.js with the default `uniqueKeys: true`.

use crate::nodes::node::{NodeId, Nodes, Pair, ScalarValue};

/// `a === b || (isScalar(a) && isScalar(b) && a.value === b.value)`.
pub fn map_includes(nodes: &Nodes, items: &[Pair], search: NodeId) -> bool {
    items.iter().any(|pair| match pair.key {
        Some(key) => is_equal(nodes, key, search),
        None => false,
    })
}

fn is_equal(nodes: &Nodes, a: NodeId, b: NodeId) -> bool {
    if a == b {
        return true;
    }
    match (nodes.get(a).scalar(), nodes.get(b).scalar()) {
        (Some(a), Some(b)) => strict_equals(&a.value, &b.value),
        _ => false,
    }
}

/// `===` on scalar values: NaN is not equal to itself, and dates, buffers and symbols are objects compared by
/// identity, so two nodes never share one.
fn strict_equals(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Null, ScalarValue::Null) => true,
        (ScalarValue::Bool(a), ScalarValue::Bool(b)) => a == b,
        (ScalarValue::Number(a), ScalarValue::Number(b)) => a == b,
        (ScalarValue::String(a), ScalarValue::String(b)) => a == b,
        _ => false,
    }
}
