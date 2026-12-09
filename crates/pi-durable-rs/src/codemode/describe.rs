//! What the model reads about code mode: the tool's fixed description (the script environment and `api()`, which
//! looks up APIs), and the `codemode` prompt section, which says what the tools the model is offered resolve to in
//! scripts and lists the namespaces of the other tools scripts can call, one line each, and the names of the other
//! tools, with declarations only within a token budget (none by default). Every selected extension's namespace is
//! listed whether or not it has tools yet, so the section stays the same when an extension's deferred tools come and go
//! (an MCP server connecting); the tool's description never changes.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use indexmap::IndexMap;
use pi_durable_rs_codemode::discovery::{
    CODEMODE_DESCRIPTION, DiscoveryCatalog, DiscoveryNamespace, DiscoveryTool, offered_tools_line,
};
use pi_durable_rs_codemode::{
    CodemodeJsonSchema, CodemodeToolDeclaration, RenderToolSignatureOptions, render_tool_sample,
};
use serde_json::json;

use crate::codemode::models::{CODEMODE_INTERNAL_PREFIX, MODELS_DESCRIPTION};
use crate::harness::types::{Agent, AsToolRegistration, Extension, ToolNamespace};

/// Default token budget of the tool declarations in the `codemode` section: none, so the section lists namespaces and
/// tool names, and scripts look up APIs with `api()`.
pub const DEFAULT_CODEMODE_INLINE_BUDGET: f64 = 0.0;

static TEXT_OUTPUT_SCHEMA: LazyLock<CodemodeJsonSchema> =
    LazyLock::new(|| json!({ "type": "string" }));

/// The code mode tool's description: the script environment and its globals, the same for every conversation.
pub fn codemode_description(models: bool) -> String {
    if models {
        format!("{CODEMODE_DESCRIPTION}\n\n{}", *MODELS_DESCRIPTION)
    } else {
        CODEMODE_DESCRIPTION.to_owned()
    }
}

/// What a script sees of a tool: its declaration. Tools without an output schema resolve to their text output.
pub fn declaration_of<T: AsToolRegistration>(tool: &T) -> CodemodeToolDeclaration<'_> {
    let tool = tool.registration();
    CodemodeToolDeclaration {
        name: &tool.name,
        description: Some(&tool.description),
        input_schema: Some(&tool.parameters),
        output_schema: Some(
            tool.structured_output_schema
                .as_ref()
                .unwrap_or(&TEXT_OUTPUT_SCHEMA),
        ),
    }
}

/// `toolSample` of a tool: its description and TypeScript declaration.
pub fn sample_of<T: AsToolRegistration>(tool: &T) -> String {
    render_tool_sample(&declaration_of(tool), RenderToolSignatureOptions::default())
}

/// What `api()` and the other discovery globals answer from for `agent`: the tools its scripts can call, each in its
/// extension's namespace, and the namespaces its extensions declare. A subagent tool can hand a child
/// `discover(&discovery_catalog(agent), DiscoveryGlobal::Api, namespaces)` so it starts with the APIs its task needs.
pub fn discovery_catalog<T: AsToolRegistration>(agent: &Agent<T>) -> DiscoveryCatalog<'_> {
    let namespaces = tool_namespaces(&agent.extensions);
    DiscoveryCatalog {
        tools: agent
            .callable
            .iter()
            .filter(|tool| {
                !tool
                    .registration()
                    .name
                    .starts_with(CODEMODE_INTERNAL_PREFIX)
            })
            .map(|tool| discovery_tool(tool, &namespaces))
            .collect(),
        namespaces: declared_namespaces(&agent.extensions)
            .into_iter()
            .map(discovery_namespace)
            .collect(),
    }
}

fn discovery_tool<'a, T: AsToolRegistration>(
    tool: &'a T,
    namespaces: &HashMap<&str, &'a ToolNamespace>,
) -> DiscoveryTool<'a> {
    let declaration = declaration_of(tool);
    DiscoveryTool {
        namespace: namespaces
            .get(declaration.name)
            .map(|namespace| namespace.name.as_str()),
        declaration,
    }
}

fn discovery_namespace(namespace: &ToolNamespace) -> DiscoveryNamespace<'_> {
    DiscoveryNamespace {
        name: &namespace.name,
        description: Some(&namespace.description),
        instructions: namespace.instructions.as_deref(),
        aliases: Vec::new(),
    }
}

/// The namespace of each tool the extensions bring, by tool name: its extension's `namespace`. A tool several
/// extensions name belongs to the first one's (with none when the first declares none).
pub fn namespaces_of<T: AsToolRegistration>(
    extensions: &[Arc<Extension<T>>],
) -> HashMap<String, ToolNamespace> {
    tool_namespaces(extensions)
        .into_iter()
        .map(|(name, namespace)| (name.to_owned(), namespace.clone()))
        .collect()
}

/// [`namespaces_of`], borrowing from the extensions.
fn tool_namespaces<T: AsToolRegistration>(
    extensions: &[Arc<Extension<T>>],
) -> HashMap<&str, &ToolNamespace> {
    let mut namespaces = HashMap::new();
    let mut seen = HashSet::new();
    for extension in extensions {
        for tool in extension.tools.iter().flatten() {
            let name = tool.registration().name.as_str();
            if !seen.insert(name) {
                continue;
            }
            if let Some(namespace) = &extension.namespace {
                namespaces.insert(name, namespace);
            }
        }
    }
    namespaces
}

/// The namespaces the extensions declare, by name (the first declaration of a name wins), sorted by name.
pub fn declared_namespaces<T: AsToolRegistration>(
    extensions: &[Arc<Extension<T>>],
) -> Vec<&ToolNamespace> {
    let mut by_name: IndexMap<&str, &ToolNamespace> = IndexMap::new();
    for extension in extensions {
        if let Some(namespace) = &extension.namespace {
            by_name.entry(&namespace.name).or_insert(namespace);
        }
    }
    let mut namespaces: Vec<&ToolNamespace> = by_name.into_values().collect();
    namespaces.sort_by(|a, b| pi_durable_rs_js::locale_compare(&a.name, &b.name));
    namespaces
}

/// The `codemode` section: what the `offered` tools (offered to the model, callable by scripts too) resolve to in
/// scripts when that is not their text, which their declarations do not say (see `offered_tools_line` of
/// pi-durable-rs-codemode); then the names of the `tools` scripts can call that have no namespace, then every
/// namespace the selected `extensions` declare, by name, one line each with its description, and tool declarations as
/// far as `budget` allows (see `codemode_section` of pi-durable-rs-codemode). The text changes only with the
/// namespaces and the tools. `None` without any of them.
pub fn codemode_section<T: AsToolRegistration>(
    tools: &[T],
    extensions: &[Arc<Extension<T>>],
    budget: f64,
    offered: &[T],
) -> Option<String> {
    let namespaces = tool_namespaces(extensions);
    let offered: Vec<CodemodeToolDeclaration<'_>> = offered.iter().map(declaration_of).collect();
    let catalog = DiscoveryCatalog {
        tools: tools
            .iter()
            .map(|tool| discovery_tool(tool, &namespaces))
            .collect(),
        namespaces: declared_namespaces(extensions)
            .into_iter()
            .map(discovery_namespace)
            .collect(),
    };
    let parts: Vec<String> = [
        offered_tools_line(&offered),
        pi_durable_rs_codemode::discovery::codemode_section(&catalog, budget, &HashSet::new()),
    ]
    .into_iter()
    .flatten()
    .collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}
