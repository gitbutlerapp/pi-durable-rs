//! The tool namespaces extensions declare, which code mode lists and the tool task reads to know which are pending.

use std::sync::Arc;

use indexmap::IndexMap;

use crate::harness::types::{AsToolRegistration, Extension, ToolNamespace};

/// The namespaces the extensions declare, theirs (`namespace`, `namespaces`) and their tools' own, by name (the first
/// declaration of a name wins), sorted by name.
pub fn declared_namespaces<T: AsToolRegistration>(
    extensions: &[Arc<Extension<T>>],
) -> Vec<&ToolNamespace> {
    let mut by_name: IndexMap<&str, &ToolNamespace> = IndexMap::new();
    for extension in extensions {
        let tools = extension.tools.iter().flatten();
        let own = tools.filter_map(|tool| tool.registration().namespace.as_ref());
        let declared = extension.namespaces.iter().flatten();
        for namespace in extension.namespace.iter().chain(declared).chain(own) {
            by_name.entry(&namespace.name).or_insert(namespace);
        }
    }
    let mut namespaces: Vec<&ToolNamespace> = by_name.into_values().collect();
    namespaces.sort_by(|a, b| pi_durable_rs_js::locale_compare(&a.name, &b.name));
    namespaces
}

/// The names of the declared namespaces that are pending (`ToolNamespace::pending`: their tools may still arrive).
pub fn pending_namespaces<T: AsToolRegistration>(extensions: &[Arc<Extension<T>>]) -> Vec<String> {
    declared_namespaces(extensions)
        .into_iter()
        .filter(|namespace| namespace.pending)
        .map(|namespace| namespace.name.clone())
        .collect()
}
