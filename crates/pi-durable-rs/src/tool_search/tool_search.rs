//! The `tool_search` tool, a copy of the coding agent's: the model searches the deferred tools it is not offered yet,
//! and the matches are loaded with `control.addTools`, so the next request offers them. Loading writes the
//! conversation's `modelTools` (its `add`), so loaded tools stay offered on that branch, also after a compaction.

use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use pi_durable_rs_ai::types::{TextContent, TextOrImageContent};
use pi_durable_rs_codemode::CodemodeToolDeclaration;
use pi_durable_rs_codemode::discovery::{DiscoveryCatalog, DiscoveryTool, search_catalog};
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::{num, obj, opt, str};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::harness::define::{define_extension, define_tool};
use crate::harness::types::{
    Extension, ToolCaller, ToolControl, ToolExecutionResult, ToolRegistration, ToolReplay,
    ToolReturn,
};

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

/// The errors `tool_search` throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ToolSearchError {
    #[error("query must not be empty")]
    EmptyQuery,
    #[error("limit must be a positive integer")]
    InvalidLimit,
}

pub fn create_tool_search_tool() -> ToolRegistration {
    define_tool(ToolRegistration {
        name: TOOL_SEARCH_TOOL_NAME.to_owned(),
        description: TOOL_SEARCH_DESCRIPTION.clone(),
        parameters: TOOL_SEARCH_SCHEMA.clone(),
        constrained_sampling: None,
        namespace: None,
        replay: Some(ToolReplay::Safe),
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        subject: None,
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
                if pi_durable_rs_js::trim(&query).is_empty() {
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
                let catalog = DiscoveryCatalog {
                    tools: candidates
                        .iter()
                        .map(|tool| DiscoveryTool {
                            declaration: CodemodeToolDeclaration {
                                name: &tool.name,
                                description: Some(&tool.description),
                                input_schema: Some(&tool.parameters),
                                output_schema: None,
                            },
                            namespace: None,
                        })
                        .collect(),
                    namespaces: Vec::new(),
                };
                let loaded: Vec<String> = search_catalog(&catalog, &query, max, None)
                    .into_iter()
                    .map(|tool| tool.declaration.name.to_owned())
                    .collect();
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
                                let first_line = pi_durable_rs_js::trim(description)
                                    .split('\n')
                                    .next()
                                    .unwrap_or("");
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
