//! Port of packages/durable/src/codemode/describe.ts at upstream 0b251093e, with the app's patch change 1
//! (patches/ts/01-codemode-section.patch).
//!
//! What the model reads about code mode, copied from the coding agent's code mode: the tool's fixed description (the
//! script environment and its globals), and the `codemode` prompt section, which lists the tools scripts can call that
//! the model is not offered directly as TypeScript declarations, grouped by the namespaces their extensions declare and limited to a token budget. Tools
//! that do not fit, and deferred tools, are found with `searchTools()`. Every selected extension's namespace is listed
//! (with its description) whether or not it has tools yet, so the section stays the same when an extension's deferred
//! tools come and go (an MCP server connecting); the tool's description never changes.
//!
//! Deviations from upstream:
//! - The functions take any tool type a registry holds (`T: AsToolRegistration`).
//! - `declaredNamespaces` sorts with [`locale_compare`], which follows ICU's root collation for ASCII (punctuation,
//!   then digits, then letters case-insensitively, lower case first on a tie) and compares other characters by code
//!   point; upstream uses `String.prototype.localeCompare`.
//! - Lengths are UTF-16 code units, as upstream's.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock};

use indexmap::IndexMap;
use pi_codemode::{
    CodemodeJsonSchema, CodemodeToolDeclaration, RenderToolSignatureOptions, render_tool_sample,
    to_codemode_identifier,
};
use serde_json::json;

use crate::codemode::models::MODELS_DESCRIPTION;
use crate::harness::types::{AsToolRegistration, Extension, ToolNamespace};

/// Default token budget of the tool declarations in the `codemode` section, as in the coding agent.
pub const DEFAULT_CODEMODE_INLINE_BUDGET: f64 = 3000.0;
/// Characters per token when estimating the cost of a tool section.
const CHARS_PER_TOKEN: f64 = 4.0;

static TEXT_OUTPUT_SCHEMA: LazyLock<CodemodeJsonSchema> =
    LazyLock::new(|| json!({ "type": "string" }));

const DESCRIPTION_INTRO: &str = "Run JavaScript that calls other tools. The input is raw JavaScript (not JSON, no code fence), run as an async function body in a QuickJS sandbox: top-level `await` and `return` work. No Node, file system, network, or timers.
- `await tools.<name>({ ...args })` resolves to a string, or an object if the tool's declaration says so, and rejects with an Error on failure. A tool whose declaration returns an object resolves on failure too when it returned that object; check its fields. Calls still running when the script ends are cancelled.
- The script survives a restart: it resumes where it was, without running finished calls again.
- Optional first line: `// @options: {\"max_output_tokens\": 10000, \"timeout_ms\": 60000}`";

/// The code mode tool's description: the script environment and its globals, the same for every conversation.
pub fn codemode_description(models: bool) -> String {
    let globals = [
        "Globals:",
        "- `text(value)`, `image(dataUrlOrImageBlock)`, `console.log(...)`, and top-level `return` add output; `exit()` ends the script. With several text items, each starts with a `==> text N/M <==` line, and `console` lines follow the other output in one `<console_output>` block. `image()` also saves the image to a temp file and the result names its path.",
        "- `store(key, value)` and `load(key)` keep JSON values across codemode calls.",
        "- `ALL_TOOLS`, `await searchTools(query, { limit?, namespace? })`, `await describeTool(name)`, `await describeNamespace(name)`: find tools the `codemode` section does not list.",
    ];
    let mut parts = vec![DESCRIPTION_INTRO.to_owned(), globals.join("\n")];
    if models {
        parts.push(MODELS_DESCRIPTION.clone());
    }
    parts.push(
        "The `codemode` section of the system prompt lists the tools scripts can call that you are not offered directly, by namespace, as far as space allows."
            .to_owned(),
    );
    parts.join("\n\n")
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

/// The namespace of each tool the extensions bring, by tool name: its extension's `namespace`. A tool several
/// extensions name belongs to the first one's (with none when the first declares none).
pub fn namespaces_of<T: AsToolRegistration>(
    extensions: &[Arc<Extension<T>>],
) -> HashMap<String, ToolNamespace> {
    let mut namespaces = HashMap::new();
    let mut seen = HashSet::new();
    for extension in extensions {
        for tool in extension.tools.iter().flatten() {
            let name = &tool.registration().name;
            if !seen.insert(name.clone()) {
                continue;
            }
            if let Some(namespace) = &extension.namespace {
                namespaces.insert(name.clone(), namespace.clone());
            }
        }
    }
    namespaces
}

/// The primary weight of an ASCII character in ICU's root collation: controls and spaces, punctuation and symbols in
/// CLDR order, digits, then letters.
fn primary_weight(char: char) -> (u32, u32) {
    const PUNCTUATION: &str = "_-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$";
    if char.is_ascii_control() || char == ' ' {
        return (0, char as u32);
    }
    if let Some(index) = PUNCTUATION.find(char) {
        return (1, index as u32);
    }
    if char.is_ascii_digit() {
        return (2, char as u32);
    }
    if char.is_ascii_alphabetic() {
        return (3, char.to_ascii_lowercase() as u32);
    }
    (4, char as u32)
}

/// `a.localeCompare(b)` for the names of namespaces (see the module's deviations).
pub fn locale_compare(a: &str, b: &str) -> Ordering {
    let primary = |text: &str| text.chars().map(primary_weight).collect::<Vec<_>>();
    primary(a)
        .cmp(&primary(b))
        // Lower case first at the tertiary level.
        .then_with(|| {
            let tertiary = |text: &str| {
                text.chars()
                    .map(|char| char.is_ascii_uppercase())
                    .collect::<Vec<_>>()
            };
            tertiary(a).cmp(&tertiary(b))
        })
        .then_with(|| a.cmp(b))
}

/// The namespaces the extensions declare, by name (the first declaration of a name wins), sorted by name.
pub fn declared_namespaces<T: AsToolRegistration>(
    extensions: &[Arc<Extension<T>>],
) -> Vec<ToolNamespace> {
    let mut by_name: IndexMap<String, ToolNamespace> = IndexMap::new();
    for extension in extensions {
        if let Some(namespace) = &extension.namespace
            && !by_name.contains_key(&namespace.name)
        {
            by_name.insert(namespace.name.clone(), namespace.clone());
        }
    }
    let mut namespaces: Vec<ToolNamespace> = by_name.into_values().collect();
    namespaces.sort_by(|a, b| locale_compare(&a.name, &b.name));
    namespaces
}

/// `### \`id\` (\`raw name\`)` followed by the tool's description and declaration.
fn render_tool_section<T: AsToolRegistration>(tool: &T) -> String {
    let name = &tool.registration().name;
    let id = to_codemode_identifier(name);
    let heading = if &id == name {
        format!("### `{id}`")
    } else {
        format!("### `{id}` (`{name}`)")
    };
    format!("{heading}\n{}", pi_js::trim(&sample_of(tool)))
}

struct CatalogEntry {
    name: String,
    section: String,
    cost: f64,
}

struct CatalogGroup {
    namespace: Option<ToolNamespace>,
    entries: Vec<CatalogEntry>,
}

/// Pick the tool sections that fit the budget: in each round every group (tools without a namespace first, then
/// namespaces by name) places its cheapest remaining tool; a group whose next tool does not fit drops out while the
/// others continue. Every namespace is represented before any namespace is complete.
fn select_catalog(groups: &[CatalogGroup], budget: f64) -> HashSet<String> {
    let mut queues: Vec<VecDeque<&CatalogEntry>> = groups
        .iter()
        .map(|group| {
            let mut entries: Vec<&CatalogEntry> = group.entries.iter().collect();
            // A stable sort, as `Array.prototype.sort`.
            entries.sort_by(|a, b| a.cost.total_cmp(&b.cost));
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
            shown.insert(next.name.clone());
            queue.pop_front();
            !queue.is_empty()
        });
    }
    shown
}

/// The `codemode` section: an intro saying every tool the model is offered (`offered`, by name) can also be called from a
/// script, then the other tools scripts can call (ungrouped ones first), then every namespace the selected
/// `extensions` declare, by name, as `## <name>` and its description, each followed by its tools' declarations as far as
/// the budget allows. Headers carry no counts, so the text changes only with the declared tools. `None` without
/// callable tools and namespaces.
pub fn codemode_section<T: AsToolRegistration>(
    tools: &[T],
    offered: &HashSet<String>,
    extensions: &[Arc<Extension<T>>],
    budget: f64,
) -> Option<String> {
    let namespaces = declared_namespaces(extensions);
    if tools.is_empty() && namespaces.is_empty() {
        return None;
    }
    let tool_namespaces = namespaces_of(extensions);
    let mut ungrouped = CatalogGroup {
        namespace: None,
        entries: Vec::new(),
    };
    let mut groups: IndexMap<String, CatalogGroup> = namespaces
        .into_iter()
        .map(|namespace| {
            (
                namespace.name.clone(),
                CatalogGroup {
                    namespace: Some(namespace),
                    entries: Vec::new(),
                },
            )
        })
        .collect();
    for tool in tools
        .iter()
        .filter(|tool| !offered.contains(&tool.registration().name))
    {
        let name = &tool.registration().name;
        let section = render_tool_section(tool);
        let cost = (pi_js::utf16_len(&section) as f64 / CHARS_PER_TOKEN).ceil();
        let entry = CatalogEntry {
            name: name.clone(),
            section,
            cost,
        };
        match tool_namespaces.get(name) {
            None => ungrouped.entries.push(entry),
            Some(namespace) => groups
                .get_mut(&namespace.name)
                .expect("a declared namespace")
                .entries
                .push(entry),
        }
    }
    let mut ordered = vec![ungrouped];
    ordered.extend(groups.into_values());
    let shown = select_catalog(&ordered, budget);

    let mut tool_sections = vec![
        "Every tool you are offered directly can also be called as `await tools.<name>(args)`, with the same arguments. It resolves to a string, or to an object where its declaration says so: `await describeTool(name)` shows the declaration. Below are the tools scripts can call that you are not offered directly. Find the ones not listed with `searchTools()`.".to_owned(),
    ];
    for CatalogGroup { namespace, entries } in &ordered {
        if let Some(namespace) = namespace {
            tool_sections.push(format!(
                "## {}\n{}",
                namespace.name,
                pi_js::trim(&namespace.description)
            ));
        }
        for entry in entries {
            if shown.contains(&entry.name) {
                tool_sections.push(entry.section.clone());
            }
        }
    }
    Some(tool_sections.join("\n\n"))
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use serde_json::json;

    use super::*;
    use crate::harness::types::{ToolRegistration, ToolReturn};

    fn tool(name: &str, description: &str) -> ToolRegistration {
        ToolRegistration {
            name: name.to_owned(),
            description: description.to_owned(),
            parameters: json!({ "type": "object", "properties": {} }),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|_, _, _| {
                async { Ok(ToolReturn::Result(Default::default())) }.boxed()
            }),
            cancel: None,
        }
    }

    fn extension(
        name: &str,
        namespace: Option<&str>,
        tools: Vec<ToolRegistration>,
    ) -> Arc<Extension> {
        let mut extension = Extension::new(name);
        extension.namespace = namespace.map(|name| ToolNamespace {
            name: name.to_owned(),
            description: format!(" The {name} tools. "),
            instructions: None,
        });
        extension.tools = Some(tools);
        Arc::new(extension)
    }

    #[test]
    fn the_section_groups_tools_by_namespace() {
        let read = tool("read", "Read a file.");
        let issue = tool("linear-issue", "Get an issue.");
        let extensions = vec![
            extension("files", None, vec![read.clone()]),
            extension("linear", Some("linear"), vec![issue.clone()]),
            extension("slack", Some("Slack"), Vec::new()),
        ];
        let section =
            codemode_section(&[read, issue], &HashSet::new(), &extensions, 3000.0).unwrap();
        assert!(
            section.starts_with("Every tool you are offered directly can also be called as `await tools.<name>(args)`, with the same arguments. It resolves to a string, or to an object where its declaration says so: `await describeTool(name)` shows the declaration. Below are the tools scripts can call that you are not offered directly. Find the ones not listed with `searchTools()`.\n\n### `read`\nRead a file.\n\ncodemode tool declaration:\n```ts\n"),
            "{section}"
        );
        let linear = section.find("## linear\nThe linear tools.").unwrap();
        let slack = section.find("## Slack\nThe Slack tools.").unwrap();
        let issue = section.find("### `linear_issue` (`linear-issue`)").unwrap();
        assert!(linear < issue && issue < slack, "{section}");
        assert_eq!(
            codemode_section::<ToolRegistration>(&[], &HashSet::new(), &[], 3000.0),
            None
        );
    }

    #[test]
    fn tools_past_the_budget_are_left_out() {
        let tools = vec![tool("a", "A."), tool("b", "B.")];
        let extensions = vec![extension("x", None, tools.clone())];
        let cost = (pi_js::utf16_len(&render_tool_section(&tools[0])) as f64 / 4.0).ceil();
        let section = codemode_section(&tools, &HashSet::new(), &extensions, cost).unwrap();
        assert!(section.contains("### `a`"));
        assert!(!section.contains("### `b`"));
    }

    #[test]
    fn offered_tools_are_left_out() {
        let tools = vec![tool("a", "A."), tool("b", "B.")];
        let extensions = vec![extension("x", None, tools.clone())];
        let offered = HashSet::from(["a".to_owned()]);
        let section = codemode_section(&tools, &offered, &extensions, 3000.0).unwrap();
        assert!(!section.contains("### `a`"), "{section}");
        assert!(section.contains("### `b`"), "{section}");
        let all = HashSet::from(["a".to_owned(), "b".to_owned()]);
        let section = codemode_section(&tools, &all, &extensions, 3000.0).unwrap();
        assert!(!section.contains("###"), "{section}");
    }

    #[test]
    fn namespaces_sort_as_locale_compare_does() {
        let mut names = vec!["beta", "Alpha", "alpha", "a_b", "a-b", "a1", "ab"];
        names.sort_by(|a, b| locale_compare(a, b));
        assert_eq!(
            names,
            vec!["a_b", "a-b", "a1", "ab", "alpha", "Alpha", "beta"]
        );
        assert!(codemode_description(true).contains("`models` (all functions return promises):"));
        assert!(!codemode_description(false).contains("`models`"));
    }
}
