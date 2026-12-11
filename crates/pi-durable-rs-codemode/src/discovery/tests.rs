use std::collections::HashSet;

use serde_json::{Value, json};

use super::*;

fn api(catalog: &DiscoveryCatalog<'_>, args: Vec<Value>) -> String {
    match discover(catalog, DiscoveryGlobal::Api, &args) {
        Ok(Some(Value::String(text))) => text,
        other => panic!("api() answered {other:?}"),
    }
}

fn tool<'a>(
    name: &'a str,
    namespace: Option<&'a str>,
    description: &'a str,
    input_schema: Option<&'a Value>,
    output_schema: Option<&'a Value>,
) -> DiscoveryTool<'a> {
    DiscoveryTool {
        declaration: CodemodeToolDeclaration {
            name,
            description: Some(description),
            input_schema,
            output_schema,
        },
        namespace,
    }
}

fn namespace<'a>(name: &'a str) -> DiscoveryNamespace<'a> {
    DiscoveryNamespace {
        name,
        ..DiscoveryNamespace::default()
    }
}

mod discover {
    use super::*;

    struct Schemas {
        release_input: Value,
        release_output: Value,
        issues_input: Value,
        issues_output: Value,
        invoices_input: Value,
        invoices_output: Value,
        read_input: Value,
    }

    fn result(structured: Value) -> Value {
        let content = json!({
            "title": "McpContent",
            "type": "object",
            "properties": { "type": { "enum": ["text", "image"] }, "text": { "type": "string" } },
            "required": ["type"],
        });
        json!({
            "type": "object",
            "properties": { "content": { "type": "array", "items": content }, "structuredContent": structured },
            "required": ["content"],
        })
    }

    fn schemas() -> Schemas {
        Schemas {
            release_input: json!({
                "type": "object",
                "properties": { "repo": { "type": "string", "description": "Repository, e.g. octo/cat." } },
                "required": ["repo"],
            }),
            release_output: result(json!({
                "type": "object",
                "properties": {
                    "tag": { "type": "string" },
                    "author": { "type": "object", "properties": { "login": { "type": "string" } } },
                },
            })),
            issues_input: json!({
                "type": "object",
                "properties": { "repo": { "type": "string" }, "state": { "enum": ["open", "closed"] } },
            }),
            issues_output: result(json!({})),
            invoices_input: json!({
                "type": "object",
                "properties": { "account": { "type": "string", "description": "Account slug" } },
                "required": ["account"],
            }),
            invoices_output: json!({
                "type": "object",
                "properties": { "amount": { "type": "integer", "description": "Cents" } },
            }),
            read_input: json!({ "type": "object", "properties": { "path": { "type": "string" } } }),
        }
    }

    fn catalog(schemas: &Schemas) -> DiscoveryCatalog<'_> {
        DiscoveryCatalog {
            namespaces: vec![
                DiscoveryNamespace {
                    name: "mcp__github",
                    description: Some("GitHub"),
                    instructions: Some("Repositories are owner/name."),
                    aliases: Vec::new(),
                    pending: false,
                },
                DiscoveryNamespace {
                    name: "billing",
                    description: Some("Invoices"),
                    instructions: None,
                    aliases: vec!["money"],
                    pending: false,
                },
            ],
            tools: vec![
                tool(
                    "mcp__github__get_release",
                    Some("mcp__github"),
                    "Get the latest release of a repository. Drafts are left out.",
                    Some(&schemas.release_input),
                    Some(&schemas.release_output),
                ),
                tool(
                    "mcp__github__list_issues",
                    Some("mcp__github"),
                    "List issues of a repository.",
                    Some(&schemas.issues_input),
                    Some(&schemas.issues_output),
                ),
                tool(
                    "list_invoices",
                    Some("billing"),
                    "List invoices of an account.\nPages hold 10; pass next_cursor for the next page.",
                    Some(&schemas.invoices_input),
                    Some(&schemas.invoices_output),
                ),
                tool(
                    "read",
                    None,
                    "Read a file.",
                    Some(&schemas.read_input),
                    None,
                ),
            ],
        }
    }

    #[test]
    fn shows_a_small_namespace_whole_under_its_header_in_any_spelling() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        let text = api(&catalog, vec![json!("GitHub")]);
        assert_eq!(text, api(&catalog, vec![json!("mcp__github")]));
        assert!(
            text.contains("// mcp__github\n// Repositories are owner/name."),
            "{text}"
        );
        assert!(text.contains("// Get the latest release of a repository. Drafts are left out."));
        assert!(text.contains(
            "tools.mcp__github__get_release(args: { repo: string /* Repository, e.g. octo/cat */ }): Promise<{ content: McpContent[]; structuredContent?: { tag?: string; author?: { login?: string } } }>;"
        ), "{text}");
        // A titled type is declared once per answer.
        assert_eq!(text.matches("type McpContent = ").count(), 1, "{text}");
        assert!(api(&catalog, vec![json!("money")]).contains("tools.list_invoices("));
    }

    #[test]
    fn shows_a_large_namespace_as_an_index_of_its_tool_names() {
        let input = json!({ "type": "object", "properties": { "id": { "type": "string" } } });
        let names: Vec<(String, String)> = (0..300)
            .map(|index| {
                (
                    format!("big__tool_{index}"),
                    format!("Tool number {index} does a thing with a long description of what exactly it does."),
                )
            })
            .collect();
        let many = DiscoveryCatalog {
            namespaces: vec![namespace("big")],
            tools: names
                .iter()
                .map(|(name, description)| tool(name, Some("big"), description, Some(&input), None))
                .collect(),
        };
        let text = api(&many, vec![json!("big")]);
        assert!(
            text.starts_with("// big\n// 300 tools, called as tools.big__<name>(args). Signatures, several names at once: api(\"tool_0\", \"tool_1\"); search: api({ query: \"what you want to do\", namespace: \"big\" }).\ntool_0, tool_1, "),
            "{text}"
        );
        // An object that is neither a search nor a namespace says what api() takes.
        assert_eq!(
            api(&many, vec![json!({ "tool": "tool_7" })]),
            "// api() takes tool and namespace names, { query, namespace?, limit? } and { namespace }"
        );
        assert!(api(&many, vec![json!("tool_7")]).contains("tools.big__tool_7("));
    }

    #[test]
    fn shows_tools_by_name_with_their_whole_description_and_field_notes() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        let text = api(&catalog, vec![json!("billing.list_invoices")]);
        assert_eq!(text, api(&catalog, vec![json!("list_invoices")]));
        assert!(text.contains(
            "// List invoices of an account.\n// Pages hold 10; pass next_cursor for the next page."
        ));
        assert!(
            text.contains("Promise<{ amount?: number /* Cents */ }>"),
            "{text}"
        );
    }

    #[test]
    fn never_shows_a_titled_type_with_less_detail_than_a_use_asks_for() {
        let note = format!("The item's name, {}end.", "long ".repeat(40));
        let input = json!({
            "type": "object",
            "properties": {
                "item": { "title": "Item", "type": "object", "properties": { "name": { "type": "string", "description": note } } },
            },
        });
        let shop = DiscoveryCatalog {
            namespaces: Vec::new(),
            tools: vec![tool(
                "shop_create",
                None,
                "Create an item.",
                Some(&input),
                None,
            )],
        };
        // The search hit shows short notes; the tool asked for by name in the same answer shows them whole.
        let text = api(
            &shop,
            vec![json!({ "query": "create item" }), json!("shop_create")],
        );
        assert!(
            text.contains(&format!("{} */", &note[..note.len() - 1])),
            "{text}"
        );
    }

    #[test]
    fn finds_a_tool_by_its_name_within_its_namespace_and_every_tool_a_spelling_fits() {
        let notes_tool = |name: &'static str, description: &'static str| {
            tool(name, Some("notes"), description, None, None)
        };
        let notes = DiscoveryCatalog {
            namespaces: vec![namespace("notes")],
            tools: vec![
                notes_tool("notes__list", "notes__list."),
                notes_tool("notes__read", "notes__read."),
            ],
        };
        for name in ["notes.list", "Notes/list", "notes__list", "list"] {
            assert_eq!(
                api(&notes, vec![json!(name)]),
                "// notes\n// notes__list.\ntools.notes__list(args: unknown): Promise<unknown>;",
                "{name}"
            );
        }
        // The tool a spelling names by its full name wins: `tools.notes.list()` calls `notes__list`, not `list`.
        let mut with_list = notes.clone();
        with_list.tools.push(notes_tool("list", "list."));
        let text = api(&with_list, vec![json!("notes.list")]);
        assert!(text.contains("tools.notes__list("), "{text}");
        assert!(!text.contains("tools.list("), "{text}");
        // A bare name that fits tools of several namespaces shows them all.
        let mut shelves = notes.clone();
        shelves.namespaces.push(namespace("books"));
        shelves.tools.push(tool(
            "books__list",
            Some("books"),
            "books__list.",
            None,
            None,
        ));
        let both = api(&shelves, vec![json!("list")]);
        assert!(both.contains("tools.notes__list("), "{both}");
        assert!(both.contains("tools.books__list("), "{both}");
        // `_` is no separator: `notes.list` does not name `notes_list`.
        let single = DiscoveryCatalog {
            namespaces: notes.namespaces.clone(),
            tools: vec![notes_tool("notes_list", "notes_list.")],
        };
        assert!(
            api(&single, vec![json!("notes.list")])
                .contains("// no namespace or tool named \"notes.list\"")
        );
    }

    #[test]
    fn searches_showing_the_first_hits_as_signatures_and_the_rest_one_line_each() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        let text = api(
            &catalog,
            vec![json!({ "query": "repository issues release invoices file" })],
        );
        assert!(text.contains("// best matches for \"repository issues release invoices file\""));
        assert!(
            text.contains("// full signatures: api(\"<name>\")"),
            "{text}"
        );
        let brief = regex::Regex::new(r"\n\w+\([a-z?, ]*\) — ").unwrap();
        assert!(brief.is_match(&text), "{text}");
        assert!(
            api(&catalog, vec![json!("latest release")])
                .contains("// no namespace or tool named \"latest release\"; searching instead")
        );
        assert_eq!(
            api(&catalog, vec![json!({ "namespace": "billing" })]),
            api(&catalog, vec![json!("billing")])
        );
        // A search within a namespace small enough to show whole shows it whole.
        assert_eq!(
            api(
                &catalog,
                vec![json!({ "query": "invoices", "namespace": "billing" })]
            ),
            api(&catalog, vec![json!("billing")])
        );
        assert_eq!(
            api(&catalog, vec![json!({ "query": "x", "namespace": "nope" })]),
            "// no namespace named \"nope\""
        );
    }

    #[test]
    fn shows_a_search_hits_short_description_whole() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        assert!(
            api(
                &catalog,
                vec![json!({ "query": "invoices account", "limit": 1 })]
            )
            .contains(
                "// List invoices of an account.\n// Pages hold 10; pass next_cursor for the next page."
            )
        );
    }

    #[test]
    fn outlines_outputs_in_search_hits() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        let text = api(
            &catalog,
            vec![json!({ "query": "latest release", "limit": 1 })],
        );
        assert!(
            text.contains("structuredContent?: { tag?: string; author?: {…} }"),
            "{text}"
        );
    }

    #[test]
    fn leaves_the_namespaces_own_text_out_when_searching_within_it() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        // Every github tool shares the word "repositories" of the instructions; within the namespace it decides
        // nothing.
        let found = discover(
            &catalog,
            DiscoveryGlobal::SearchTools,
            &[json!("drafts"), json!({ "namespace": "github" })],
        )
        .unwrap()
        .unwrap();
        let names: Vec<&str> = found
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["mcp__github__get_release"]);
        assert_eq!(
            discover(
                &catalog,
                DiscoveryGlobal::SearchTools,
                &[json!("owner name"), json!({ "namespace": "github" })],
            ),
            Ok(Some(json!([])))
        );
    }

    #[test]
    fn keeps_answering_search_tools_describe_tool_and_describe_namespace() {
        let schemas = schemas();
        let catalog = catalog(&schemas);
        let described = discover(&catalog, DiscoveryGlobal::DescribeTool, &[json!("read")])
            .unwrap()
            .unwrap();
        assert!(
            described
                .as_str()
                .unwrap()
                .contains("codemode tool declaration:")
        );
        assert_eq!(
            discover(&catalog, DiscoveryGlobal::DescribeTool, &[json!("nope")]),
            Ok(None)
        );
        assert_eq!(
            discover(
                &catalog,
                DiscoveryGlobal::DescribeNamespace,
                &[json!("money")]
            ),
            Ok(Some(json!({
                "name": "billing",
                "description": "Invoices",
                "tools": ["list_invoices"],
            })))
        );
        let error = discover(&catalog, DiscoveryGlobal::SearchTools, &[json!(1)]).unwrap_err();
        assert_eq!(error.to_string(), "searchTools() expects a query string");
    }
}

mod codemodesection {
    use super::*;

    struct Fixture {
        input: Value,
        output: Value,
        descriptions: Vec<(String, String, Option<&'static str>)>,
    }

    fn fixture() -> Fixture {
        let mut descriptions = vec![("read_notes".to_owned(), "Read notes.".to_owned(), None)];
        for suffix in ["a", "b", "c"] {
            descriptions.push((
                format!("mcp__github__{suffix}"),
                format!("GitHub {suffix}."),
                Some("mcp__github"),
            ));
        }
        descriptions.push((
            "mcp__docs__search".to_owned(),
            "Search docs.".to_owned(),
            Some("mcp__docs"),
        ));
        descriptions.push((
            "mcp__docs__long".to_owned(),
            "Long ".repeat(200),
            Some("mcp__docs"),
        ));
        Fixture {
            input: json!({ "type": "object", "properties": {} }),
            output: json!({ "type": "string" }),
            descriptions,
        }
    }

    fn catalog(fixture: &Fixture) -> DiscoveryCatalog<'_> {
        DiscoveryCatalog {
            tools: fixture
                .descriptions
                .iter()
                .map(|(name, description, namespace)| {
                    tool(
                        name,
                        *namespace,
                        description,
                        Some(&fixture.input),
                        Some(&fixture.output),
                    )
                })
                .collect(),
            namespaces: vec![
                DiscoveryNamespace {
                    name: "mcp__github",
                    description: Some("GitHub server"),
                    instructions: Some("Long usage guide."),
                    aliases: Vec::new(),
                    pending: false,
                },
                namespace("mcp__docs"),
            ],
        }
    }

    #[test]
    fn lists_tool_names_and_namespaces_without_instructions_with_a_zero_budget() {
        let fixture = fixture();
        assert_eq!(
            codemode_section(&catalog(&fixture), 0, &HashSet::new()).as_deref(),
            Some(
                "Tools scripts can call: read_notes\nNamespaces of tools scripts can call; a namespace is not a tool, api(\"<namespace>\") shows its tools:\n- mcp__docs\n- mcp__github: GitHub server"
            )
        );
    }

    #[test]
    fn fills_the_budget_round_robin_cheapest_first() {
        let fixture = fixture();
        let catalog = catalog(&fixture);
        // Each small declaration costs about 42 tokens: one tool per group, then one more.
        let section = codemode_section(&catalog, 170, &HashSet::new()).unwrap();
        assert!(section.contains("### `read_notes`"), "{section}");
        assert!(!section.contains("Tools scripts can call:"), "{section}");
        assert!(
            section.contains("- mcp__docs\n\n### `mcp__docs__search`"),
            "{section}"
        );
        assert!(!section.contains("### `mcp__docs__long`"), "{section}");
        assert!(
            section.contains("- mcp__github: GitHub server\n\n### `mcp__github"),
            "{section}"
        );
        assert_eq!(
            codemode_section(&catalog, 170, &HashSet::new()),
            Some(section)
        );
    }

    #[test]
    fn shortens_namespace_descriptions_to_fit_keeping_every_name() {
        let names: Vec<String> = (0..100).map(|index| format!("ns{index}")).collect();
        let description = "x".repeat(400);
        let many = DiscoveryCatalog {
            tools: Vec::new(),
            namespaces: names
                .iter()
                .map(|name| DiscoveryNamespace {
                    name,
                    description: Some(&description),
                    ..DiscoveryNamespace::default()
                })
                .collect(),
        };
        let section = codemode_section(&many, 0, &HashSet::new()).unwrap();
        let lines: Vec<&str> = section.split('\n').skip(1).collect();
        assert_eq!(lines.len(), 100);
        assert!(utf16_len(&lines.join("\n")) <= 4096);
        assert!(
            regex::Regex::new("^- ns99: x+…$")
                .unwrap()
                .is_match(lines[99]),
            "{}",
            lines[99]
        );
    }

    #[test]
    fn drops_every_description_when_the_names_alone_exceed_the_namespace_lines() {
        let names: Vec<String> = (0..1000).map(|index| format!("ns{index}")).collect();
        let many = DiscoveryCatalog {
            tools: Vec::new(),
            namespaces: names
                .iter()
                .map(|name| DiscoveryNamespace {
                    name,
                    description: Some("x"),
                    ..DiscoveryNamespace::default()
                })
                .collect(),
        };
        let section = codemode_section(&many, 0, &HashSet::new()).unwrap();
        let lines: Vec<&str> = section.split('\n').skip(1).collect();
        assert_eq!(lines.len(), 1000);
        assert_eq!(lines[0], "- ns0");
        assert_eq!(lines[999], "- ns999");
    }

    #[test]
    fn marks_a_pending_namespace_without_tools_as_connecting_in_the_section_api_and_searches() {
        let note = "connecting: its tools are not listed yet; a call to one by name waits for it";
        let fixture = fixture();
        let pending = DiscoveryCatalog {
            tools: vec![tool(
                "mcp__docs__search",
                Some("mcp__docs"),
                "Search.",
                Some(&fixture.input),
                Some(&fixture.output),
            )],
            namespaces: vec![
                DiscoveryNamespace {
                    name: "mcp__blender",
                    description: Some("Blender"),
                    pending: true,
                    ..DiscoveryNamespace::default()
                },
                // Pending with a tool already there: not marked.
                DiscoveryNamespace {
                    name: "mcp__docs",
                    pending: true,
                    ..DiscoveryNamespace::default()
                },
            ],
        };
        let section = codemode_section(&pending, 0, &HashSet::new()).unwrap_or_default();
        assert!(
            section.contains(&format!("- mcp__blender ({note}): Blender")),
            "{section}"
        );
        assert!(
            section.split('\n').any(|line| line == "- mcp__docs"),
            "{section}"
        );
        assert_eq!(
            api(&pending, vec![json!("mcp__blender")]),
            format!("// mcp__blender ({note})")
        );
        assert!(api(&pending, vec![json!({ "query": "search" })]).contains(
            "// not searched, still connecting: mcp__blender; look again in a later script, or call a tool by name"
        ));
    }

    #[test]
    fn names_the_namespaces_a_lookup_reads_not_those_a_search_across_namespaces_would() {
        let fixture = fixture();
        let catalog = catalog(&fixture);
        let named = |global: DiscoveryGlobal, args: Vec<Value>| -> Vec<&str> {
            named_namespaces(&catalog, global, &args)
                .into_iter()
                .map(|namespace| namespace.name)
                .collect()
        };
        assert_eq!(
            named(
                DiscoveryGlobal::Api,
                vec![
                    json!("docs"),
                    json!("mcp__docs__search"),
                    json!({ "query": "q" })
                ]
            ),
            ["mcp__docs"]
        );
        assert_eq!(
            named(
                DiscoveryGlobal::Api,
                vec![json!({ "query": "q", "namespace": "github" })]
            ),
            ["mcp__github"]
        );
        assert_eq!(
            named(DiscoveryGlobal::Api, vec![json!("Docs.Search")]),
            ["mcp__docs"]
        );
        assert!(named(DiscoveryGlobal::Api, vec![json!("search the docs")]).is_empty());
        assert!(named(DiscoveryGlobal::SearchTools, vec![json!("q")]).is_empty());
        assert_eq!(
            named(
                DiscoveryGlobal::SearchTools,
                vec![json!("q"), json!({ "namespace": "docs" })]
            ),
            ["mcp__docs"]
        );
        assert_eq!(
            named(
                DiscoveryGlobal::DescribeTool,
                vec![json!("mcp__docs__search")]
            ),
            ["mcp__docs"]
        );
        assert_eq!(
            named(DiscoveryGlobal::DescribeNamespace, vec![json!("GitHub")]),
            ["mcp__github"]
        );
    }

    #[test]
    fn shows_inline_tools_whatever_the_budget_and_nothing_for_an_empty_catalog() {
        let fixture = fixture();
        let inline = HashSet::from(["mcp__docs__long"]);
        let section = codemode_section(&catalog(&fixture), 0, &inline).unwrap();
        assert!(
            section.contains("- mcp__docs\n\n### `mcp__docs__long`"),
            "{section}"
        );
        assert!(!section.contains("### `mcp__docs__search`"), "{section}");
        assert_eq!(
            codemode_section(&DiscoveryCatalog::default(), 1000, &HashSet::new()),
            None
        );
    }
}

mod offeredtoolsline {
    use super::*;

    fn declaration<'a>(name: &'a str, output_schema: &'a Value) -> CodemodeToolDeclaration<'a> {
        CodemodeToolDeclaration {
            name,
            output_schema: Some(output_schema),
            ..CodemodeToolDeclaration::default()
        }
    }

    #[test]
    fn names_the_script_call_and_result_of_tools_that_do_not_resolve_to_text_sharing_entries_of_the_same_shape()
     {
        let text = json!({ "type": "string" });
        let bash = json!({
            "type": "object",
            "properties": { "output": { "type": "string" }, "exitCode": { "type": "number" } },
            "required": ["output", "exitCode"],
        });
        let mcp_result = json!({
            "type": "object",
            "properties": { "content": { "type": "array" }, "structuredContent": {}, "isError": { "type": "boolean" } },
            "required": ["content"],
        });
        let line = offered_tools_line(&[
            declaration("read", &text),
            declaration("bash", &bash),
            declaration("mcp__billing__list_invoices", &mcp_result),
            declaration("mcp__dev-radius__search", &mcp_result),
        ]);
        assert_eq!(
            line.as_deref(),
            Some(
                "In scripts, the tools you are offered resolve to text, except: `tools.bash()` to `{ output, exitCode }`; `tools.mcp__billing__list_invoices()`, `tools.mcp__dev_radius__search()` to `{ content, structuredContent?, isError? }`."
            )
        );
    }

    #[test]
    fn says_nothing_when_every_tool_resolves_to_text() {
        let text = json!({ "type": "string" });
        assert_eq!(offered_tools_line(&[declaration("edit", &text)]), None);
        assert_eq!(offered_tools_line(&[]), None);
    }
}

mod firstsentence {
    use super::*;

    #[test]
    fn ends_at_a_period_followed_by_whitespace() {
        assert_eq!(first_sentence("List issues. Paginated."), "List issues.");
    }

    #[test]
    fn ends_at_an_abbreviation_too() {
        assert_eq!(
            first_sentence("Search issues, e.g. by label."),
            "Search issues, e.g."
        );
    }

    #[test]
    fn ends_at_the_first_line() {
        assert_eq!(first_sentence("List issues\nPaginated."), "List issues");
    }
}
