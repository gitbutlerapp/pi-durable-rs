//! Tool discovery for code mode hosts: what the model is told up front (the tool's description and the `codemode`
//! prompt section listing namespaces), and the answers of the discovery globals and of a host's tool search over one
//! catalog of tools and namespaces. `api(...)` is the one scripts are told about; `searchTools()`, `describeTool()`
//! and `describeNamespace()` keep answering for scripts written against them.
//!
//! `api()` answers in compact TypeScript: one line per type, parameter notes as `/* ... */` comments, the first
//! sentence of a description in lists and the whole description when a tool is asked for by name. A namespace too
//! large to show whole is shown as an index of its tool names.
//!
//! Lengths and budgets count UTF-16 code units, as JavaScript's `.length` does.

use std::collections::{HashSet, VecDeque};

use indexmap::IndexMap;
use pi_durable_rs_js::{
    collapse_whitespace, is_js_whitespace, js_string, locale_compare, object_entries, stringify,
    trim, trim_end, utf16_len, utf16_slice,
};
use serde_json::{Map, Value};

use crate::declarations::{
    CodemodeToolDeclaration, RenderToolSignatureOptions, describe_tool_output, is_identifier,
    render_tool_sample, resolve_schema_ref,
};
use crate::names::to_codemode_identifier;
use crate::ranking::{SearchDocument, rank_documents, tool_search_text};
use crate::types::CodemodeJsonSchema;

/// A tool in a [`DiscoveryCatalog`]: its declaration and the name of its namespace.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DiscoveryTool<'a> {
    pub declaration: CodemodeToolDeclaration<'a>,
    pub namespace: Option<&'a str>,
}

/// A namespace in a [`DiscoveryCatalog`]. `aliases` are other names scripts may look it up by. `pending`: its tools may
/// still arrive (an MCP server connecting), so a script may call them before they are listed
/// (`CodemodeExecuteOptions::pending_namespaces`); while the catalog has none of them, it is listed as connecting.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscoveryNamespace<'a> {
    pub name: &'a str,
    pub description: Option<&'a str>,
    pub instructions: Option<&'a str>,
    pub aliases: Vec<&'a str>,
    pub pending: bool,
}

/// What the discovery globals answer from: the tools a script can call and the namespaces they belong to.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DiscoveryCatalog<'a> {
    pub tools: Vec<DiscoveryTool<'a>>,
    pub namespaces: Vec<DiscoveryNamespace<'a>>,
}

/// The discovery globals [`discover`] answers, called with spread arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiscoveryGlobal {
    Api,
    SearchTools,
    DescribeTool,
    DescribeNamespace,
}

impl DiscoveryGlobal {
    /// Every discovery global, in the order hosts declare them.
    pub const ALL: [DiscoveryGlobal; 4] = [
        DiscoveryGlobal::Api,
        DiscoveryGlobal::SearchTools,
        DiscoveryGlobal::DescribeTool,
        DiscoveryGlobal::DescribeNamespace,
    ];

    /// The global's name in scripts.
    pub fn name(self) -> &'static str {
        match self {
            DiscoveryGlobal::Api => "api",
            DiscoveryGlobal::SearchTools => "searchTools",
            DiscoveryGlobal::DescribeTool => "describeTool",
            DiscoveryGlobal::DescribeNamespace => "describeNamespace",
        }
    }

    /// The discovery global named `name`, if it is one.
    pub fn from_name(name: &str) -> Option<DiscoveryGlobal> {
        DiscoveryGlobal::ALL
            .into_iter()
            .find(|global| global.name() == name)
    }
}

/// The invalid arguments [`discover`] rejects.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DiscoveryError {
    #[error("searchTools() expects a query string")]
    SearchQuery,
    #[error("searchTools() limit must be a positive integer")]
    SearchLimit,
    #[error("searchTools() namespace must be a string")]
    SearchNamespace,
    #[error("describeTool() expects a tool name")]
    ToolName,
    #[error("describeNamespace() expects a namespace name")]
    NamespaceName,
}

/// Results of `searchTools()` unless it says `limit`.
const DEFAULT_SEARCH_LIMIT: usize = 8;

/// Answer a call of discovery global `global` with the script's arguments `args`. `None` is `undefined`.
pub fn discover(
    catalog: &DiscoveryCatalog<'_>,
    global: DiscoveryGlobal,
    args: &[Value],
) -> Result<Option<Value>, DiscoveryError> {
    match global {
        DiscoveryGlobal::Api => {
            // An array argument stands for its items, one level deep.
            let flat: Vec<&Value> = args
                .iter()
                .flat_map(|arg| match arg {
                    Value::Array(items) => items.as_slice(),
                    Value::Null
                    | Value::Bool(_)
                    | Value::Number(_)
                    | Value::String(_)
                    | Value::Object(_) => std::slice::from_ref(arg),
                })
                .collect();
            Ok(Some(Value::String(answer_api(catalog, &flat))))
        }
        DiscoveryGlobal::SearchTools => search_tools(catalog, args).map(Some),
        DiscoveryGlobal::DescribeTool => {
            describe_tool(catalog, args.first()).map(|found| found.map(Value::String))
        }
        DiscoveryGlobal::DescribeNamespace => describe_namespace(catalog, args.first()),
    }
}

/// The code mode tool's description, the same for every conversation: the script environment and `api()`. Hosts
/// append their extras (the `models` API, a docs path) and list the tools in the `codemode` prompt section
/// ([`codemode_section`]).
pub const CODEMODE_DESCRIPTION: &str = r#"Run JavaScript in a sandbox: the input is the raw body of an async function (not JSON, no code fence). Tools are `await tools.<name>(args)`: the tools you are offered, and the tools and namespaces in the `codemode` section. Calls resolve to JSON values, or text for tools without an output type, and reject on failure, unless a tool with an output type resolves with a value reporting it (check its fields). Only what you `return` or `text()` comes back, so filter, join and count inside the script. The sandbox is plain JavaScript without Node or browser APIs (no `process`, `require`, `fs`, `fetch` or timers): reach files, commands and the network through tools.
Before first use, `return await api(...)` shows APIs: a namespace (signatures, or its tool names when it is large), tools by name (with their whole documentation), or `{ query: "what you want to do", namespace? }` to search. Ask for everything you need in one call; "…" marks text cut short.
Also: `console.log()`, `image(dataUrlOrImageBlock)`, `exit()`, `store(key, value)`/`load(key)` across calls, an optional first line `// @options: {"max_output_tokens": 10000, "timeout_ms": 60000}`."#;

/// How a pending namespace without listed tools is marked where it is listed: what a script can do about it.
const PENDING_NOTE: &str =
    "connecting: its tools are not listed yet; a call to one by name waits for it";

/// Characters per token when estimating the cost of a declaration in the `codemode` section.
const CHARS_PER_TOKEN: usize = 4;

/// Characters of the namespace lines together. Descriptions shrink evenly to fit, as the coding agent's MCP server
/// list does, so hundreds of namespaces do not flood the prompt; names are always listed.
const NAMESPACE_LINES_CHARS: usize = 4096;

/// A tool's declaration in the `codemode` section, and its estimated tokens.
struct SectionEntry<'a> {
    name: &'a str,
    text: String,
    cost: usize,
}

/// The `codemode` prompt section: the names of the catalog's tools without a namespace, then the catalog's namespaces
/// by name, one line each with its description. Declarations follow (tools without a namespace first, then each
/// namespace's under its line) as far as `budget` (estimated tokens) allows, and always for the tools in `inline`; a
/// tool shown with its declaration is not named. Hosts pick the tools and namespaces; `None` when there are none.
pub fn codemode_section(
    catalog: &DiscoveryCatalog<'_>,
    budget: usize,
    inline: &HashSet<&str>,
) -> Option<String> {
    if catalog.tools.is_empty() && catalog.namespaces.is_empty() {
        return None;
    }
    let mut namespaces: Vec<&DiscoveryNamespace<'_>> = catalog.namespaces.iter().collect();
    namespaces.sort_by(|a, b| locale_compare(a.name, b.name));
    let mut ungrouped: Vec<SectionEntry<'_>> = Vec::new();
    // A namespace name declared twice keeps its first place.
    let mut groups: IndexMap<&str, Vec<SectionEntry<'_>>> = namespaces
        .iter()
        .map(|namespace| (namespace.name, Vec::new()))
        .collect();
    for tool in &catalog.tools {
        let name = tool.declaration.name;
        let id = to_codemode_identifier(name);
        let heading = if id == name {
            format!("### `{id}`")
        } else {
            format!("### `{id}` (`{name}`)")
        };
        let sample = render_tool_sample(&tool.declaration, RenderToolSignatureOptions::default());
        let text = format!("{heading}\n{}", trim(&sample));
        let cost = utf16_len(&text).div_ceil(CHARS_PER_TOKEN);
        let entry = SectionEntry { name, text, cost };
        match tool
            .namespace
            .and_then(|namespace| groups.get_mut(namespace))
        {
            Some(group) => group.push(entry),
            None => ungrouped.push(entry),
        }
    }
    let budgeted: Vec<Vec<&SectionEntry<'_>>> = std::iter::once(&ungrouped)
        .chain(groups.values())
        .map(|entries| {
            entries
                .iter()
                .filter(|entry| !inline.contains(entry.name))
                .collect()
        })
        .collect();
    let mut shown = select_declarations(budgeted, budget);
    shown.extend(inline);

    let declarations = |entries: &[SectionEntry<'_>]| -> Vec<String> {
        entries
            .iter()
            .filter(|entry| shown.contains(entry.name))
            .map(|entry| format!("\n{}\n", entry.text))
            .collect()
    };
    let mut lines = declarations(&ungrouped);
    let unlisted: Vec<String> = ungrouped
        .iter()
        .filter(|entry| !shown.contains(entry.name))
        .map(|entry| to_codemode_identifier(entry.name))
        .collect();
    if !unlisted.is_empty() {
        lines.push(format!("Tools scripts can call: {}", unlisted.join(", ")));
    }
    if !namespaces.is_empty() {
        lines.push(
            "Namespaces of tools scripts can call; a namespace is not a tool, api(\"<namespace>\") shows its tools:"
                .to_owned(),
        );
    }
    let heads: Vec<String> = namespaces
        .iter()
        .map(|namespace| {
            if is_connecting(namespace, groups[namespace.name].len()) {
                format!("{} ({PENDING_NOTE})", namespace.name)
            } else {
                namespace.name.to_owned()
            }
        })
        .collect();
    // Each description also takes a ": " separator.
    let names: usize = heads.iter().map(|head| utf16_len(head) + 3).sum();
    // Saturating: a share below zero drops every description, as a share of zero does.
    let per_line =
        (NAMESPACE_LINES_CHARS.saturating_sub(names) / namespaces.len().max(1)).saturating_sub(2);
    for (namespace, head) in namespaces.iter().zip(&heads) {
        let whole = collapse_whitespace(trim(namespace.description.unwrap_or("")));
        let summary = if utf16_len(&whole) <= per_line {
            whole
        } else if per_line > 1 {
            format!(
                "{}…",
                trim_end(&utf16_slice(&whole, 0, Some(per_line as isize - 1)))
            )
        } else {
            String::new()
        };
        lines.push(if summary.is_empty() {
            format!("- {head}")
        } else {
            format!("- {head}: {summary}")
        });
        lines.extend(declarations(&groups[namespace.name]));
    }
    Some(lines.join("\n"))
}

/// Whether a namespace shows as connecting: it is pending and none of its `tools` are there yet.
fn is_connecting(namespace: &DiscoveryNamespace<'_>, tools: usize) -> bool {
    namespace.pending && tools == 0
}

/// The namespaces a discovery call names, for a host to wait for those still pending before it answers: a namespace or
/// a namespace's tool by name (`api("blender")`, `api("blender.render")`, `describeTool("mcp__blender__render")`), or
/// the namespace of a search within one. A search across namespaces names none: it answers from what is there, listing
/// the connecting namespaces it could not search.
pub fn named_namespaces<'c, 'a>(
    catalog: &'c DiscoveryCatalog<'a>,
    global: DiscoveryGlobal,
    args: &[Value],
) -> Vec<&'c DiscoveryNamespace<'a>> {
    let names: Vec<&Value> = match global {
        DiscoveryGlobal::Api => args
            .iter()
            .flat_map(|arg| match arg {
                Value::Array(items) => items.as_slice(),
                Value::Null
                | Value::Bool(_)
                | Value::Number(_)
                | Value::String(_)
                | Value::Object(_) => std::slice::from_ref(arg),
            })
            .filter_map(|arg| match arg {
                Value::Object(arg) => arg.get("namespace"),
                Value::Null
                | Value::Bool(_)
                | Value::Number(_)
                | Value::String(_)
                | Value::Array(_) => Some(arg),
            })
            .collect(),
        DiscoveryGlobal::SearchTools => match args.get(1) {
            Some(Value::Object(options)) => options.get("namespace").into_iter().collect(),
            _ => Vec::new(),
        },
        DiscoveryGlobal::DescribeTool | DiscoveryGlobal::DescribeNamespace => {
            args.first().into_iter().collect()
        }
    };
    let mut named: Vec<&'c DiscoveryNamespace<'a>> = Vec::new();
    for name in names.into_iter().filter_map(Value::as_str) {
        let wanted = loose_name(name);
        for namespace in &catalog.namespaces {
            let matches = loose_names(namespace).any(|alias| {
                wanted == alias
                    || wanted
                        .strip_prefix(alias.as_str())
                        .is_some_and(|rest| rest.starts_with("__"))
            });
            if matches && !named.iter().any(|seen| std::ptr::eq(*seen, namespace)) {
                named.push(namespace);
            }
        }
    }
    named
}

/// What the tools the model is offered resolve to in scripts, in one line, for hosts whose tool declarations do not
/// say it: ``In scripts, the tools you are offered resolve to text, except: `tools.bash()` to `{ output, exit_code }`.``
/// Without it, models guess (a string, the page a direct call shows) and spend a script finding out. Tools that
/// resolve to their text are left out, so a host with text tools only pays nothing; tools whose results look the same
/// (the MCP tools of servers without output schemas) share one entry. `None` when every tool resolves to text.
pub fn offered_tools_line(tools: &[CodemodeToolDeclaration<'_>]) -> Option<String> {
    let mut calls_by_shape: IndexMap<String, Vec<String>> = IndexMap::new();
    for tool in tools {
        let Some(shape) = describe_tool_output(tool.name, tool.output_schema) else {
            continue;
        };
        calls_by_shape
            .entry(shape)
            .or_default()
            .push(format!("`tools.{}()`", to_codemode_identifier(tool.name)));
    }
    if calls_by_shape.is_empty() {
        return None;
    }
    let entries: Vec<String> = calls_by_shape
        .iter()
        .map(|(shape, calls)| format!("{} to {shape}", calls.join(", ")))
        .collect();
    Some(format!(
        "In scripts, the tools you are offered resolve to text, except: {}.",
        entries.join("; ")
    ))
}

/// The declarations that fit the budget: in each round every group (tools without a namespace first, then namespaces
/// by name) places its cheapest remaining tool; a group whose next tool does not fit drops out while the others
/// continue. Every namespace is represented before any namespace is complete.
fn select_declarations<'a>(groups: Vec<Vec<&SectionEntry<'a>>>, budget: usize) -> HashSet<&'a str> {
    let mut queues: Vec<VecDeque<&SectionEntry<'a>>> = groups
        .into_iter()
        .map(|mut entries| {
            // Stable, so tools of equal cost keep their catalog order.
            entries.sort_by_key(|entry| entry.cost);
            entries.into()
        })
        .collect();
    let mut shown = HashSet::new();
    let mut remaining = budget;
    let mut active: Vec<usize> = (0..queues.len())
        .filter(|index| !queues[*index].is_empty())
        .collect();
    while !active.is_empty() {
        active.retain(|index| {
            let queue = &mut queues[*index];
            let next = queue[0];
            if next.cost > remaining {
                return false;
            }
            remaining -= next.cost;
            shown.insert(next.name);
            queue.pop_front();
            !queue.is_empty()
        });
    }
    shown
}

/// `searchTools(query, { limit?, namespace? })`: the best matches, each with its declaration.
fn search_tools(catalog: &DiscoveryCatalog<'_>, args: &[Value]) -> Result<Value, DiscoveryError> {
    let Some(Value::String(query)) = args.first() else {
        return Err(DiscoveryError::SearchQuery);
    };
    // Options that are not an object set nothing.
    let options = args.get(1).and_then(Value::as_object);
    let limit = match options.and_then(|options| options.get("limit")) {
        None | Some(Value::Null) => DEFAULT_SEARCH_LIMIT,
        Some(Value::Number(limit)) => match limit.as_f64() {
            Some(limit) if limit.fract() == 0.0 && limit > 0.0 => limit as usize,
            _ => return Err(DiscoveryError::SearchLimit),
        },
        Some(_) => return Err(DiscoveryError::SearchLimit),
    };
    let namespace = match options.and_then(|options| options.get("namespace")) {
        None | Some(Value::Null) => None,
        Some(Value::String(namespace)) => Some(namespace.as_str()),
        Some(_) => return Err(DiscoveryError::SearchNamespace),
    };
    // An empty namespace is no namespace.
    let within = namespace
        .filter(|namespace| !namespace.is_empty())
        .map(|namespace| find_namespaces(catalog, namespace));
    let found = search_catalog(catalog, query, limit, within.as_deref())
        .into_iter()
        .map(|tool| {
            let mut value = Map::new();
            value.insert(
                "name".to_owned(),
                Value::String(to_codemode_identifier(tool.declaration.name)),
            );
            value.insert(
                "description".to_owned(),
                Value::String(render_tool_sample(
                    &tool.declaration,
                    RenderToolSignatureOptions::default(),
                )),
            );
            Value::Object(value)
        })
        .collect();
    Ok(Value::Array(found))
}

/// `describeTool(name)`: the tool's declaration, or `None`.
fn describe_tool(
    catalog: &DiscoveryCatalog<'_>,
    name: Option<&Value>,
) -> Result<Option<String>, DiscoveryError> {
    let Some(Value::String(name)) = name else {
        return Err(DiscoveryError::ToolName);
    };
    Ok(catalog
        .tools
        .iter()
        .find(|candidate| {
            candidate.declaration.name == name
                || &to_codemode_identifier(candidate.declaration.name) == name
        })
        .map(|tool| render_tool_sample(&tool.declaration, RenderToolSignatureOptions::default())))
}

/// `describeNamespace(name)`: the namespace with its instructions and the identifiers of its tools, or `None`.
fn describe_namespace(
    catalog: &DiscoveryCatalog<'_>,
    name: Option<&Value>,
) -> Result<Option<Value>, DiscoveryError> {
    let Some(Value::String(name)) = name else {
        return Err(DiscoveryError::NamespaceName);
    };
    let id = to_codemode_identifier(name);
    let Some(namespace) = catalog.namespaces.iter().find(|candidate| {
        std::iter::once(&candidate.name)
            .chain(&candidate.aliases)
            .any(|alias| alias == name || to_codemode_identifier(alias) == id)
    }) else {
        return Ok(None);
    };
    let mut value = Map::new();
    value.insert("name".to_owned(), Value::from(namespace.name));
    if let Some(description) = namespace.description.filter(|text| !text.is_empty()) {
        value.insert("description".to_owned(), Value::from(description));
    }
    if let Some(instructions) = namespace.instructions.filter(|text| !text.is_empty()) {
        value.insert("instructions".to_owned(), Value::from(instructions));
    }
    value.insert(
        "tools".to_owned(),
        tools_of(catalog, namespace)
            .map(|tool| Value::String(to_codemode_identifier(tool.declaration.name)))
            .collect(),
    );
    Ok(Some(Value::Object(value)))
}

/// The `limit` best matches for `query` among the catalog's tools, best first (BM25 over names, descriptions,
/// parameters and namespace text), among the tools of `within` when given. Within namespaces their text is left out:
/// every candidate shares it, so its words would match every tool instead of telling them apart. A host's own tool
/// search (`tool_search`) ranks with it, as `searchTools()` and `api()` do.
pub fn search_catalog<'c, 'a>(
    catalog: &'c DiscoveryCatalog<'a>,
    query: &str,
    limit: usize,
    within: Option<&[&DiscoveryNamespace<'a>]>,
) -> Vec<&'c DiscoveryTool<'a>> {
    let pool: Vec<&DiscoveryTool<'a>> = match within {
        None => catalog.tools.iter().collect(),
        Some(within) => catalog
            .tools
            .iter()
            .filter(|tool| {
                within
                    .iter()
                    .any(|namespace| Some(namespace.name) == tool.namespace)
            })
            .collect(),
    };
    let documents: Vec<SearchDocument> = pool
        .iter()
        .map(|tool| {
            // Of namespaces declared under one name, the last one counts.
            let namespace = match (within, tool.namespace) {
                (None, Some(name)) => catalog
                    .namespaces
                    .iter()
                    .rev()
                    .find(|namespace| namespace.name == name),
                _ => None,
            };
            SearchDocument {
                name: tool.declaration.name.to_owned(),
                text: tool_search_text(tool.declaration.description, tool.declaration.input_schema),
                namespace_text: namespace.map(|namespace| {
                    [
                        namespace.name,
                        namespace.description.unwrap_or(""),
                        namespace.instructions.unwrap_or(""),
                    ]
                    .join(" ")
                }),
            }
        })
        .collect();
    rank_documents(query, &documents, limit)
        .into_iter()
        .filter_map(|name| {
            pool.iter()
                .find(|tool| tool.declaration.name == name)
                .copied()
        })
        .collect()
}

fn tools_of<'c, 'a>(
    catalog: &'c DiscoveryCatalog<'a>,
    namespace: &DiscoveryNamespace<'a>,
) -> impl Iterator<Item = &'c DiscoveryTool<'a>> {
    let name = namespace.name;
    catalog
        .tools
        .iter()
        .filter(move |tool| tool.namespace == Some(name))
}

/// A name as models write it: lowercase, `.` and `/` as `__`, other characters invalid in identifiers as `_`, without
/// a leading `mcp__`. `GitHub`, `mcp__github` and `github` are one name; `github.get_me` is `github__get_me`.
fn loose_name(name: &str) -> String {
    let identifier = to_codemode_identifier(&trim(name).replace(['.', '/'], "__"));
    // An identifier is ASCII.
    let lower = identifier.to_ascii_lowercase();
    match lower.strip_prefix("mcp__") {
        Some(rest) => rest.to_owned(),
        None => lower,
    }
}

/// The namespaces `name` names, in any spelling (see [`loose_name`]), by their name or an alias.
fn find_namespaces<'c, 'a>(
    catalog: &'c DiscoveryCatalog<'a>,
    name: &str,
) -> Vec<&'c DiscoveryNamespace<'a>> {
    let wanted = loose_name(name);
    catalog
        .namespaces
        .iter()
        .filter(|namespace| loose_names(namespace).any(|alias| alias == wanted))
        .collect()
}

/// A namespace's name and aliases as [`loose_name`]s.
fn loose_names<'n>(namespace: &'n DiscoveryNamespace<'_>) -> impl Iterator<Item = String> + 'n {
    std::iter::once(&namespace.name)
        .chain(&namespace.aliases)
        .map(|alias| loose_name(alias))
}

/// Tools a bare name may mean (`get_me` for `mcp__github__get_me`) are listed up to this many.
const MAX_NAME_MATCHES: usize = 5;

/// The tools `name` names: the tool it names by its full name in any spelling (`notes.list` for `notes__list`, the
/// tool `tools.notes.list()` calls); else every tool it names with its namespace in front (`billing.list_invoices`
/// for `list_invoices` in namespace `billing`); else tools whose name ends in `__<name>` (`get_me` for
/// `mcp__github__get_me`), so a spelling that fits several tools shows them all.
fn find_tools<'c, 'a>(catalog: &'c DiscoveryCatalog<'a>, name: &str) -> Vec<&'c DiscoveryTool<'a>> {
    let wanted = loose_name(name);
    let named: Vec<_> = catalog
        .tools
        .iter()
        .filter(|tool| loose_name(tool.declaration.name) == wanted)
        .collect();
    if !named.is_empty() {
        return named;
    }
    let prefixed: Vec<_> = catalog
        .tools
        .iter()
        .filter(|tool| {
            tool.namespace.is_some_and(|namespace| {
                wanted
                    == format!(
                        "{}__{}",
                        loose_name(namespace),
                        loose_name(tool.declaration.name)
                    )
            })
        })
        .collect();
    if !prefixed.is_empty() {
        return prefixed;
    }
    let suffix = format!("__{wanted}");
    catalog
        .tools
        .iter()
        .filter(|tool| loose_name(tool.declaration.name).ends_with(&suffix))
        .take(MAX_NAME_MATCHES)
        .collect()
}

/// Results of an `api()` search unless it says `limit`.
const API_SEARCH_LIMIT: usize = 6;
/// Search results after this many are one line each.
const FULL_SEARCH_HITS: usize = 2;
/// A namespace whose signatures are longer than this many characters is shown as an index of its tool names.
const NAMESPACE_BUDGET: usize = 6000;
/// Namespace instructions longer than this are not shown in answers.
const INSTRUCTIONS_CHARS: usize = 400;

/// `api(...args)`: each argument is a namespace (its signatures, or an index of its tools when large), a tool by name
/// (its whole documentation), `{ query, namespace?, limit? }` (a search), `{ namespace }` (the namespace), or a
/// string that names nothing (a search for it). Names may be written in any spelling (see [`loose_name`]).
fn answer_api(catalog: &DiscoveryCatalog<'_>, args: &[&Value]) -> String {
    let mut answer = Answer::new(catalog);
    for arg in args {
        if let Value::Object(arg) = arg {
            let query = match arg.get("query") {
                Some(Value::String(query)) => trim(query),
                _ => "",
            };
            let namespace = arg.get("namespace").and_then(Value::as_str);
            let limit = match arg.get("limit").and_then(Value::as_f64) {
                Some(limit) if limit > 0.0 => limit.ceil() as usize,
                _ => API_SEARCH_LIMIT,
            };
            if !query.is_empty() {
                answer.search(query, namespace, limit);
            } else if let Some(namespace) = namespace {
                answer.namespace(namespace);
            } else {
                answer.line(
                    "// api() takes tool and namespace names, { query, namespace?, limit? } and { namespace }"
                        .to_owned(),
                );
            }
            continue;
        }
        let name = js_string(arg);
        let namespaces = find_namespaces(catalog, &name);
        if !namespaces.is_empty() {
            for namespace in namespaces {
                answer.namespace_view(namespace);
            }
            continue;
        }
        let tools = find_tools(catalog, &name);
        if tools.is_empty() {
            answer.line(format!(
                "// no namespace or tool named \"{name}\"; searching instead"
            ));
            answer.search(&name, None, API_SEARCH_LIMIT);
        } else {
            answer.tools(&tools);
        }
    }
    answer.text()
}

/// How much of a tool a signature shows. `Summary`: the first sentence and short notes, outputs outlined. `Hit`: a
/// summary with the whole description when it is short, since models act on a search hit without asking for more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Detail {
    Summary,
    Hit,
    Full,
}

/// A search hit's description up to this many characters is shown whole.
const HIT_DESCRIPTION_CHARS: usize = 600;

/// One `api()` answer: its blocks, the namespace headers already shown, and the named types it declares.
struct Answer<'c, 'a> {
    catalog: &'c DiscoveryCatalog<'a>,
    blocks: Vec<String>,
    headers: HashSet<String>,
    types: TypeWriter<'a>,
}

impl<'c, 'a> Answer<'c, 'a> {
    fn new(catalog: &'c DiscoveryCatalog<'a>) -> Self {
        Answer {
            catalog,
            blocks: Vec::new(),
            headers: HashSet::new(),
            types: TypeWriter::default(),
        }
    }

    fn line(&mut self, text: String) {
        self.blocks.push(text);
    }

    fn namespace(&mut self, name: &str) {
        let namespaces = find_namespaces(self.catalog, name);
        if namespaces.is_empty() {
            self.line(format!("// no namespace named \"{name}\""));
        }
        for namespace in namespaces {
            self.namespace_view(namespace);
        }
    }

    /// A namespace: whole documentation when it fits the budget, else its signatures, else an index of its tools.
    fn namespace_view(&mut self, namespace: &DiscoveryNamespace<'a>) {
        if self.fitting(namespace, Detail::Full) || self.fitting(namespace, Detail::Summary) {
            return;
        }
        let tools: Vec<_> = tools_of(self.catalog, namespace).collect();
        let header = self.header(Some(namespace.name));
        let prefix = format!("{}__", namespace.name);
        let names: Vec<&str> = tools
            .iter()
            .map(|tool| {
                tool.declaration
                    .name
                    .strip_prefix(&prefix)
                    .unwrap_or(tool.declaration.name)
            })
            .collect();
        // Spelled out, since models read `api("x", ...)` as a namespace followed by a tool, or by arguments.
        let called = if tools
            .iter()
            .all(|tool| tool.declaration.name.starts_with(&prefix))
        {
            format!(
                ", called as tools.{}<name>(args)",
                to_codemode_identifier(&prefix)
            )
        } else {
            String::new()
        };
        let examples: Vec<String> = names
            .iter()
            .take(2)
            .map(|name| stringify(&Value::from(*name)))
            .collect();
        let index = format!(
            "// {} tools{called}. Signatures, several names at once: api({}); search: api({{ query: \"what you want to do\", namespace: \"{}\" }}).",
            tools.len(),
            examples.join(", "),
            namespace.name
        );
        let block = [header, index, names.join(", ")]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        self.blocks.push(block);
    }

    /// Adds the namespace's tools at `detail` when they fit the budget; whether they did.
    fn fitting(&mut self, namespace: &DiscoveryNamespace<'a>, detail: Detail) -> bool {
        let mut types = self.types.clone();
        let shown = self.headers.contains(namespace.name);
        let tools: Vec<String> = tools_of(self.catalog, namespace)
            .map(|tool| signature(tool, detail, &mut types))
            .collect();
        let header = self.header(Some(namespace.name));
        let text = std::iter::once(header)
            .chain(tools)
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        if utf16_len(&text) > NAMESPACE_BUDGET {
            if !shown {
                self.headers.remove(namespace.name);
            }
            return false;
        }
        self.types = types;
        self.blocks.push(text);
        true
    }

    /// Tools asked for by name, with their whole documentation, under their namespaces' headers.
    fn tools(&mut self, tools: &[&DiscoveryTool<'a>]) {
        let block = tools
            .iter()
            .map(|tool| {
                let header = self.header(tool.namespace);
                let signature = signature(tool, Detail::Full, &mut self.types);
                [header, signature]
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .collect::<Vec<_>>()
            .join("\n");
        self.blocks.push(block);
    }

    /// The best matches: the first few as signatures, the rest one line each. Within namespaces small enough to show
    /// whole, the namespaces with their whole documentation instead: as cheap, and a first sentence can leave out what
    /// a call must get right.
    fn search(&mut self, query: &str, namespace: Option<&str>, limit: usize) {
        let within = namespace.map(|namespace| find_namespaces(self.catalog, namespace));
        if let Some(within) = &within
            && !within.is_empty()
        {
            let mut answer = Answer::new(self.catalog);
            if within
                .iter()
                .all(|candidate| answer.fitting(candidate, Detail::Full))
            {
                for candidate in within {
                    self.fitting(candidate, Detail::Full);
                }
                return;
            }
        }
        let place = namespace.map_or_else(String::new, |namespace| format!(" in {namespace}"));
        let no_namespace = within.as_ref().is_some_and(Vec::is_empty);
        let found = if no_namespace || query.is_empty() {
            Vec::new()
        } else {
            search_catalog(self.catalog, query, limit, within.as_deref())
        };
        if found.is_empty() {
            self.line(if no_namespace {
                format!("// no namespace named \"{}\"", namespace.unwrap_or(""))
            } else {
                format!("// nothing matches \"{query}\"{place}")
            });
            if !no_namespace {
                self.unsearched(within.as_deref());
            }
            return;
        }
        let mut lines = vec![format!("// best matches for \"{query}\"{place}")];
        for (index, tool) in found.iter().enumerate() {
            if index < FULL_SEARCH_HITS {
                let header = self.header(tool.namespace);
                if !header.is_empty() {
                    lines.push(header);
                }
                lines.push(signature(tool, Detail::Hit, &mut self.types));
            } else {
                lines.push(brief(tool));
            }
        }
        if found.len() > FULL_SEARCH_HITS {
            lines.push("// full signatures: api(\"<name>\")".to_owned());
        }
        self.blocks.push(lines.join("\n"));
        self.unsearched(within.as_deref());
    }

    /// The connecting namespaces a search could not search, among `within` or all.
    fn unsearched(&mut self, within: Option<&[&DiscoveryNamespace<'a>]>) {
        let catalog = self.catalog;
        let connecting: Vec<&str> = match within {
            Some(within) => within.to_vec(),
            None => catalog.namespaces.iter().collect(),
        }
        .into_iter()
        .filter(|namespace| is_connecting(namespace, tools_of(catalog, namespace).count()))
        .map(|namespace| namespace.name)
        .collect();
        if connecting.is_empty() {
            return;
        }
        self.line(format!(
            "// not searched, still connecting: {}; look again in a later script, or call a tool by name",
            connecting.join(", ")
        ));
    }

    /// `// <namespace>` and its instructions, the first time the answer mentions the namespace; else empty. Long
    /// instructions are left to `describeNamespace()`.
    fn header(&mut self, name: Option<&str>) -> String {
        let Some(name) = name else {
            return String::new();
        };
        if !self.headers.insert(name.to_owned()) {
            return String::new();
        }
        let namespace = self
            .catalog
            .namespaces
            .iter()
            .find(|namespace| namespace.name == name);
        let connecting = namespace.is_some_and(|namespace| {
            is_connecting(namespace, tools_of(self.catalog, namespace).count())
        });
        let title = if connecting {
            format!("// {name} ({PENDING_NOTE})")
        } else {
            format!("// {name}")
        };
        let text = namespace
            .and_then(|namespace| namespace.instructions)
            .map(|instructions| trim(&collapse_whitespace(instructions)).to_owned())
            .unwrap_or_default();
        if text.is_empty() {
            return title;
        }
        if utf16_len(&text) > INSTRUCTIONS_CHARS {
            return format!("{title} (instructions: describeNamespace(\"{name}\"))");
        }
        format!("{title}\n// {}", comment(&text))
    }

    fn text(self) -> String {
        let mut parts = self.types.declarations();
        parts.extend(self.blocks);
        parts.join("\n\n")
    }
}

/// A tool as `api()` shows it: its description as comments, then `tools.<id>(args: T): Promise<R>;`. A summary shows
/// the description's first sentence, marked `…` when there is more, and outputs two levels deep; a hit shows a short
/// description whole.
fn signature<'a>(tool: &DiscoveryTool<'a>, detail: Detail, types: &mut TypeWriter<'a>) -> String {
    let description = trim(tool.declaration.description.unwrap_or(""));
    let first = first_sentence(description);
    let whole = detail == Detail::Full
        || (detail == Detail::Hit && utf16_len(description) <= HIT_DESCRIPTION_CHARS);
    let lines: Vec<String> = if whole {
        description
            .split('\n')
            .map(|line| line.strip_suffix('\r').unwrap_or(line).to_owned())
            .collect()
    } else if first.len() < description.len() {
        vec![format!("{first} …")]
    } else {
        vec![first.to_owned()]
    };
    let type_detail = if detail == Detail::Full {
        TypeDetail::Full
    } else {
        TypeDetail::Summary
    };
    let input = tool.declaration.input_schema.map_or_else(
        || "unknown".to_owned(),
        |schema| types.render(schema, type_detail, Role::Input),
    );
    let output = tool.declaration.output_schema.map_or_else(
        || "unknown".to_owned(),
        |schema| types.render(schema, type_detail, Role::Output),
    );
    let mut out: Vec<String> = lines
        .iter()
        .filter(|line| !trim(line).is_empty())
        .map(|line| format!("// {}", comment(line)))
        .collect();
    out.push(format!(
        "tools.{}(args: {input}): Promise<{output}>;",
        to_codemode_identifier(tool.declaration.name)
    ));
    out.join("\n")
}

/// A search hit past the first few: `name(a, b?) — summary`.
fn brief(tool: &DiscoveryTool<'_>) -> String {
    let empty = Map::new();
    let schema = match tool.declaration.input_schema {
        Some(Value::Object(schema)) => schema,
        _ => &empty,
    };
    let required: Vec<&str> = match schema.get("required") {
        Some(Value::Array(names)) => names.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let params: Vec<String> = match schema.get("properties") {
        Some(Value::Object(properties)) => object_entries(properties)
            .into_iter()
            .map(|(name, _)| {
                if required.contains(&name.as_str()) {
                    name.clone()
                } else {
                    format!("{name}?")
                }
            })
            .collect(),
        _ => Vec::new(),
    };
    format!(
        "{}({}) — {}",
        to_codemode_identifier(tool.declaration.name),
        params.join(", "),
        first_sentence(trim(tool.declaration.description.unwrap_or("")))
    )
}

/// The first sentence: up to the first period followed by whitespace or the end, or the first line. An abbreviation
/// ends it too: `Search issues, e.g. by label.` gives `Search issues, e.g.`
fn first_sentence(text: &str) -> &str {
    let mut end = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((index, c)) = chars.next() {
        if c == '\n' {
            break;
        }
        end = index + c.len_utf8();
        if c == '.' && chars.peek().is_none_or(|(_, next)| is_js_whitespace(*next)) {
            break;
        }
    }
    trim(&text[..end])
}

/// Text that cannot end a comment it is put in.
fn comment(text: &str) -> String {
    text.replace("*/", "*\\/")
}

/// Characters of a parameter note in a summary.
const NOTE_CHARS: usize = 120;
/// Levels of an output type a summary shows before `{…}`.
const OUTLINE_DEPTH: usize = 2;
/// Local `$ref` expansions per rendered schema, so shared definitions cannot blow up the output.
const MAX_REF_EXPANSIONS: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TypeDetail {
    Summary,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Input,
    Output,
}

/// How much of a property's description a type shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Notes {
    Whole,
    Short,
    Omitted,
}

/// A titled type declared in an answer: the schema object it was drawn from, with which notes, and its text. `schema`
/// is `None` when it was drawn with another `type` than the schema's own (see [`TypeWriter::typed`]).
#[derive(Debug, Clone)]
struct NamedType<'a> {
    schema: Option<&'a Map<String, Value>>,
    notes: Notes,
    text: String,
}

/// Renders schemas as one-line TypeScript types for one answer. A nested object schema with a `title` is declared
/// once per answer as `type <Title> = {...}` and named where it is used; a different schema under a title already
/// declared is written out. A clone's declarations can be kept by assigning it back, or dropped.
#[derive(Debug, Clone, Default)]
struct TypeWriter<'a> {
    named: IndexMap<String, NamedType<'a>>,
}

struct RenderContext<'a> {
    root: &'a Value,
    /// References being expanded on the current path, to stop at recursive types.
    resolving: HashSet<String>,
    expansions: usize,
    notes: Notes,
    /// Object levels shown before `{…}`; `None` for all.
    depth_limit: Option<usize>,
}

impl<'a> TypeWriter<'a> {
    fn declarations(&self) -> Vec<String> {
        self.named
            .iter()
            .map(|(name, named)| format!("type {name} = {};", named.text))
            .collect()
    }

    /// Inputs show parameter notes; outputs show field notes only in full, and summaries outline them.
    fn render(&mut self, schema: &'a CodemodeJsonSchema, detail: TypeDetail, role: Role) -> String {
        let notes = match (role, detail) {
            (_, TypeDetail::Full) => Notes::Whole,
            (Role::Input, TypeDetail::Summary) => Notes::Short,
            (Role::Output, TypeDetail::Summary) => Notes::Omitted,
        };
        let mut context = RenderContext {
            root: schema,
            resolving: HashSet::new(),
            expansions: 0,
            notes,
            depth_limit: (role == Role::Output && detail == TypeDetail::Summary)
                .then_some(OUTLINE_DEPTH),
        };
        self.type_of(Some(schema), 0, &mut context)
    }

    fn type_of(
        &mut self,
        schema: Option<&'a Value>,
        depth: usize,
        context: &mut RenderContext<'a>,
    ) -> String {
        let schema = match schema {
            None | Some(Value::Bool(true)) => return "unknown".to_owned(),
            Some(Value::Bool(false)) => return "never".to_owned(),
            Some(Value::Object(schema)) => schema,
            Some(Value::Null | Value::Number(_) | Value::String(_) | Value::Array(_)) => {
                return "unknown".to_owned();
            }
        };
        if let Some(Value::String(r#ref)) = schema.get("$ref") {
            return self.reference(r#ref, depth, context);
        }
        if let Some(value) = schema.get("const") {
            return stringify(value);
        }
        if let Some(Value::Array(values)) = schema.get("enum") {
            return union(values.iter().map(stringify).collect());
        }
        let variants = match (schema.get("anyOf"), schema.get("oneOf")) {
            (Some(Value::Array(variants)), _) | (_, Some(Value::Array(variants))) => Some(variants),
            _ => None,
        };
        if let Some(variants) = variants {
            return union(
                variants
                    .iter()
                    .map(|variant| self.type_of(Some(variant), depth, context))
                    .collect(),
            );
        }
        if let Some(Value::Array(parts)) = schema.get("allOf") {
            let parts: Vec<String> = parts
                .iter()
                .map(|part| self.type_of(Some(part), depth, context))
                .filter(|part| part != "unknown")
                .collect();
            if parts.is_empty() {
                return "unknown".to_owned();
            }
            return parts
                .iter()
                .map(|part| {
                    if part.contains(" | ") {
                        format!("({part})")
                    } else {
                        part.clone()
                    }
                })
                .collect::<Vec<_>>()
                .join(" & ");
        }
        self.typed(schema, schema.get("type"), Some(schema), depth, context)
    }

    /// The schema's type by its `type` keyword, `type` standing in for the schema's own. `identity` is the schema
    /// object, or `None` when `type` is an entry of the schema's `type` array: such an entry is never a declared type's
    /// schema, so a titled type is written out again rather than named.
    fn typed(
        &mut self,
        schema: &'a Map<String, Value>,
        r#type: Option<&'a Value>,
        identity: Option<&'a Map<String, Value>>,
        depth: usize,
        context: &mut RenderContext<'a>,
    ) -> String {
        match r#type {
            Some(Value::Array(entries)) => union(
                entries
                    .iter()
                    .map(|entry| self.typed(schema, Some(entry), None, depth, context))
                    .collect(),
            ),
            Some(Value::String(name)) => match name.as_str() {
                "string" => "string".to_owned(),
                "number" | "integer" => "number".to_owned(),
                "boolean" => "boolean".to_owned(),
                "null" => "null".to_owned(),
                "array" => self.array(schema, depth, context),
                "object" => self.object(schema, identity, depth, context),
                _ => "unknown".to_owned(),
            },
            None => {
                if matches!(schema.get("properties"), Some(Value::Object(_)))
                    || schema.contains_key("additionalProperties")
                {
                    return self.object(schema, identity, depth, context);
                }
                if schema.contains_key("items") {
                    return self.array(schema, depth, context);
                }
                "unknown".to_owned()
            }
            Some(Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_)) => {
                "unknown".to_owned()
            }
        }
    }

    fn array(
        &mut self,
        schema: &'a Map<String, Value>,
        depth: usize,
        context: &mut RenderContext<'a>,
    ) -> String {
        // Tuple `items` are not rendered.
        let items = match schema.get("items") {
            Some(Value::Array(_)) => None,
            items => items,
        };
        let item = self.type_of(items, depth, context);
        if is_compound(&item) {
            format!("({item})[]")
        } else {
            format!("{item}[]")
        }
    }

    fn reference(&mut self, r#ref: &str, depth: usize, context: &mut RenderContext<'a>) -> String {
        if context.resolving.contains(r#ref) || context.expansions >= MAX_REF_EXPANSIONS {
            return "unknown".to_owned();
        }
        let root = context.root;
        let Some(target) = resolve_schema_ref(r#ref, root) else {
            return "unknown".to_owned();
        };
        context.expansions += 1;
        context.resolving.insert(r#ref.to_owned());
        let result = self.type_of(Some(target), depth, context);
        context.resolving.remove(r#ref);
        result
    }

    fn object(
        &mut self,
        schema: &'a Map<String, Value>,
        identity: Option<&'a Map<String, Value>>,
        depth: usize,
        context: &mut RenderContext<'a>,
    ) -> String {
        let properties = match schema.get("properties") {
            Some(Value::Object(properties)) => object_entries(properties),
            _ => Vec::new(),
        };
        if properties.is_empty() {
            let additional = schema.get("additionalProperties");
            if let Some(additional @ Value::Object(_)) = additional {
                return format!(
                    "Record<string, {}>",
                    self.type_of(Some(additional), depth + 1, context)
                );
            }
            let closed = matches!(schema.get("properties"), Some(Value::Object(_)))
                && additional != Some(&Value::Bool(true));
            return if closed { "{}" } else { "object" }.to_owned();
        }
        if context.depth_limit.is_some_and(|limit| depth >= limit) {
            return "{…}".to_owned();
        }
        // A titled type is declared once, drawn whole; an outline cuts it at a depth that depends on where it is used,
        // and a use with other notes than its declaration's is written out, so no use shows another's detail.
        let title = match schema.get("title") {
            Some(Value::String(title))
                if depth > 0 && context.depth_limit.is_none() && is_identifier(title) =>
            {
                Some(title)
            }
            _ => None,
        };
        let declared = title.and_then(|title| self.named.get(title));
        if let (Some(title), Some(declared)) = (title, declared)
            && same_object(declared.schema, identity)
            && declared.notes == context.notes
        {
            return title.clone();
        }
        let was_declared = declared.is_some();
        let required: Vec<&str> = match schema.get("required") {
            Some(Value::Array(names)) => names.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        let members: Vec<String> = properties
            .into_iter()
            .map(|(name, property)| {
                let key = if is_identifier(name) {
                    name.clone()
                } else {
                    stringify(&Value::String(name.clone()))
                };
                let optional = if required.contains(&name.as_str()) {
                    ""
                } else {
                    "?"
                };
                let rendered = self.type_of(Some(property), depth + 1, context);
                format!("{key}{optional}: {rendered}{}", note(property, context))
            })
            .collect();
        let text = format!("{{ {} }}", members.join("; "));
        let Some(title) = title else {
            return text;
        };
        if was_declared {
            return text;
        }
        self.named.insert(
            title.clone(),
            NamedType {
                schema: identity,
                notes: context.notes,
                text,
            },
        );
        title.clone()
    }
}

/// Whether both are the same schema object, not equal copies.
fn same_object(a: Option<&Map<String, Value>>, b: Option<&Map<String, Value>>) -> bool {
    a.zip(b).is_some_and(|(a, b)| std::ptr::eq(a, b))
}

/// A property's description as ` /* note */`, cut to [`NOTE_CHARS`] in summaries.
fn note(property: &Value, context: &RenderContext<'_>) -> String {
    if context.notes == Notes::Omitted {
        return String::new();
    }
    let Some(Value::String(description)) = property.get("description") else {
        return String::new();
    };
    let collapsed = collapse_whitespace(description);
    let trimmed = trim(&collapsed);
    let text = trimmed.strip_suffix('.').unwrap_or(trimmed);
    if text.is_empty() {
        return String::new();
    }
    let text = if context.notes == Notes::Short && utf16_len(text) > NOTE_CHARS {
        format!(
            "{}…",
            trim_end(&utf16_slice(text, 0, Some(NOTE_CHARS as isize - 1)))
        )
    } else {
        text.to_owned()
    };
    format!(" /* {} */", comment(&text))
}

/// Whether a rendered type is a union or intersection at its top level, outside brackets and string literals.
fn is_compound(r#type: &str) -> bool {
    let bytes = r#type.as_bytes();
    let mut depth = 0i64;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => {
                index += 1;
                while index < bytes.len() && bytes[index] != b'"' {
                    if bytes[index] == b'\\' {
                        index += 1;
                    }
                    index += 1;
                }
            }
            b'{' | b'(' | b'[' | b'<' => depth += 1,
            b'}' | b')' | b']' | b'>' => depth -= 1,
            b'|' | b'&' if depth == 0 => return true,
            _ => {}
        }
        index += 1;
    }
    false
}

fn union(types: Vec<String>) -> String {
    let mut unique: Vec<String> = Vec::new();
    for r#type in types {
        if !unique.contains(&r#type) {
            unique.push(r#type);
        }
    }
    if unique.iter().any(|r#type| r#type == "unknown") {
        return "unknown".to_owned();
    }
    if unique.is_empty() {
        "never".to_owned()
    } else {
        unique.join(" | ")
    }
}

#[cfg(test)]
mod tests;
