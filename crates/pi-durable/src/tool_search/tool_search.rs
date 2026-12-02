//! Port of packages/durable/src/tool-search/tool-search.ts at upstream 0b251093e.
//!
//! The `tool_search` tool, a copy of the coding agent's: the model searches the deferred tools it is not offered yet,
//! and the matches are loaded with `control.addTools`, so the next request offers them. Loading writes the
//! conversation's `modelTools` (its `add`), so loaded tools stay offered on that branch, also after a compaction.
//!
//! Deviations from upstream: `schemaText`'s `seen` set holds the addresses of the subschemas inside the tool's
//! `parameters`, as JavaScript's `Set` holds object identities. Property names are read in JavaScript's
//! `Object.entries` order: array index keys ascending, then the other keys in insertion order. The thrown `Error`s are
//! [`ToolSearchError`].

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use pi_ai::types::{TextContent, TextOrImageContent};
use pi_codemode::declarations::resolve_schema_ref;
use pi_js::AbortReason;
use pi_schema::{num, obj, opt, str};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::harness::define::{define_extension, define_tool};
use crate::harness::types::{
    Extension, ToolCaller, ToolControl, ToolExecutionResult, ToolRegistration, ToolReplay,
    ToolReturn,
};
use crate::search::{SearchDocument, rank_documents};

pub const TOOL_SEARCH_TOOL_NAME: &str = "tool_search";
pub const DEFAULT_TOOL_SEARCH_LIMIT: usize = 8;

/// Fixed, so it does not change while deferred tools are registered, for example as MCP servers connect.
static TOOL_SEARCH_DESCRIPTION: LazyLock<String> = LazyLock::new(|| {
    format!(
        "# Tool discovery\n\nSearches over deferred tool metadata with BM25 and exposes matching tools for the next model call.\n\nSome of the tools, such as tools of MCP servers, may not have been provided to you upfront, and you should use this tool (`{TOOL_SEARCH_TOOL_NAME}`) to search for the required tools. For MCP tool discovery, always use `{TOOL_SEARCH_TOOL_NAME}`."
    )
});

static TOOL_SEARCH_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "query",
            str().description("Search query for deferred tools.").into(),
        ),
        (
            "limit",
            opt(num().description(format!(
                "Maximum number of tools to return. Defaults to {DEFAULT_TOOL_SEARCH_LIMIT}."
            )))
            .into(),
        ),
    ])
    .open()
    .into_value()
});

/// `tool_search` result details: the tools it loaded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSearchToolDetails {
    pub loaded: Vec<String>,
}

/// The errors `tool_search` throws, with upstream's messages.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ToolSearchError {
    #[error("query must not be empty")]
    EmptyQuery,
    #[error("limit must be a positive integer")]
    InvalidLimit,
}

fn is_object(value: &JsonValue) -> bool {
    value.is_object()
}

/// Schema descriptions and property names, recursively, following local `$ref`s into `root`. `seen` holds the
/// subschemas already reached through a reference, so recursive and shared definitions are read once, and
/// definitions no property references are not read.
fn schema_text<'a>(
    schema: Option<&'a JsonValue>,
    root: &'a JsonValue,
    parts: &mut Vec<String>,
    seen: &mut HashSet<*const JsonValue>,
) {
    let Some(JsonValue::Object(schema)) = schema else {
        return;
    };
    if let Some(JsonValue::String(reference)) = schema.get("$ref") {
        let target = resolve_schema_ref(reference, root);
        if let Some(target) = target
            && is_object(target)
            && seen.insert(std::ptr::from_ref(target))
        {
            schema_text(Some(target), root, parts, seen);
        }
    }
    if let Some(JsonValue::String(description)) = schema.get("description") {
        parts.push(description.clone());
    }
    if let Some(JsonValue::Object(properties)) = schema.get("properties") {
        // `Object.entries` order: array index keys ascending, then the others in insertion order.
        let mut entries: Vec<(&String, &JsonValue)> = properties.iter().collect();
        entries.sort_by_key(|(name, _)| match pi_js::array_index(name) {
            Some(index) => (0, index),
            None => (1, 0),
        });
        for (name, property) in entries {
            parts.push(name.clone());
            schema_text(Some(property), root, parts, seen);
        }
    }
    schema_text(schema.get("items"), root, parts, seen);
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(JsonValue::Array(variants)) = schema.get(key) {
            for variant in variants {
                schema_text(Some(variant), root, parts, seen);
            }
        }
    }
}

/// Search text of a tool: its description and its parameters' names and descriptions; the ranker reads the name.
fn search_text(tool: &ToolRegistration) -> String {
    let mut parts = vec![tool.description.clone()];
    let mut seen = HashSet::from([std::ptr::from_ref(&tool.parameters)]);
    schema_text(
        Some(&tool.parameters),
        &tool.parameters,
        &mut parts,
        &mut seen,
    );
    parts
        .into_iter()
        .filter(|part| !pi_js::trim(part).is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn create_tool_search_tool() -> ToolRegistration {
    define_tool(ToolRegistration {
        name: TOOL_SEARCH_TOOL_NAME.to_owned(),
        description: TOOL_SEARCH_DESCRIPTION.clone(),
        parameters: TOOL_SEARCH_SCHEMA.clone(),
        constrained_sampling: None,
        replay: Some(ToolReplay::Safe),
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        // Searching changes what the model is offered; scripts have their own `searchTools()`.
        callers: Some(vec![ToolCaller::Model]),
        deferred: false,
        output_limits: None,
        execute: Arc::new(|args, api, context| {
            async move {
                let query = args
                    .get("query")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if pi_js::trim(&query).is_empty() {
                    return Err(AbortReason::error(ToolSearchError::EmptyQuery));
                }
                let max = match args.get("limit") {
                    None | Some(JsonValue::Null) => DEFAULT_TOOL_SEARCH_LIMIT,
                    Some(limit) => match limit.as_f64() {
                        Some(limit) if limit.fract() == 0.0 && limit > 0.0 => limit as usize,
                        _ => return Err(AbortReason::error(ToolSearchError::InvalidLimit)),
                    },
                };
                let candidates = api.agent(&context).await?.deferred;
                let documents: Vec<SearchDocument> = candidates
                    .iter()
                    .map(|tool| SearchDocument {
                        name: tool.name.clone(),
                        text: search_text(tool),
                        namespace_text: None,
                    })
                    .collect();
                let loaded = rank_documents(&query, &documents, max);
                let text = if loaded.is_empty() {
                    "No matching tools found.".to_owned()
                } else {
                    format!(
                        "Loaded {} tool{}. They are available from your next call:\n{}",
                        loaded.len(),
                        if loaded.len() == 1 { "" } else { "s" },
                        loaded
                            .iter()
                            .map(|name| {
                                let description = candidates
                                    .iter()
                                    .find(|tool| &tool.name == name)
                                    .map_or("", |tool| tool.description.as_str());
                                let first_line =
                                    pi_js::trim(description).split('\n').next().unwrap_or("");
                                let first_line =
                                    first_line.strip_suffix('\r').unwrap_or(first_line);
                                format!("- {name}: {first_line}")
                            })
                            .collect::<Vec<_>>()
                            .join("\n")
                    )
                };
                let details = ToolSearchToolDetails {
                    loaded: loaded.clone(),
                };
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(vec![TextOrImageContent::Text(TextContent::new(text))].into()),
                    details: Some(serde_json::to_value(details).map_err(AbortReason::error)?),
                    control: (!loaded.is_empty()).then(|| ToolControl {
                        add_tools: Some(loaded),
                        ..ToolControl::default()
                    }),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        }),
        cancel: None,
    })
}

/// The `tool_search` extension: install it and select it where the model should find deferred tools.
pub fn create_tool_search_extension() -> Extension {
    let mut extension = Extension::new("tool-search");
    extension.tools = Some(vec![create_tool_search_tool()]);
    define_extension(extension)
}
