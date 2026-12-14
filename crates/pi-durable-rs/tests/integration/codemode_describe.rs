use std::sync::Arc;

use futures::FutureExt;
use pi_durable_rs::codemode::codemode::{CodemodeToolOptions, create_codemode_extension};
use pi_durable_rs::codemode::describe::{
    SectionTools, codemode_description, codemode_section, namespaces_of,
};
use pi_durable_rs::harness::define::{define_extension, define_tool};
use pi_durable_rs::harness::types::{
    Extension, SubmissionDraft, ToolCaller, ToolExecutionResult, ToolNamespace, ToolRegistration,
    ToolReturn,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, RegisterFauxProviderOptions, faux_assistant_message, faux_text,
};
use pi_durable_rs_codemode::CodemodeSandbox;
use pi_durable_rs_schema::builders::{num, obj, str};
use serde_json::Value;
use serde_json::json;

use crate::chat_support::{OpenChatOptions, all_entries, chat_setup, open_chat};
use crate::session_support::context;

/// `extra`: `Partial<ToolRegistration>`, the fields these tests set.
#[derive(Default)]
struct Extra {
    deferred: bool,
    callers: Option<Vec<ToolCaller>>,
    structured_output_schema: Option<Value>,
    namespace: Option<ToolNamespace>,
}

fn tool(name: &str, description: &str, extra: Extra) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: obj([("path", str().description("File path").into())]).into_value(),
        constrained_sampling: None,
        namespace: extra.namespace,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: extra.structured_output_schema,
        subject: None,
        callers: extra.callers,
        deferred: extra.deferred,
        output_limits: None,
        execute: Arc::new(|_, _, _| {
            async {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(Vec::new().into()),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        }),
        cancel: None,
    })
}

fn github() -> ToolNamespace {
    ToolNamespace {
        name: "mcp__github".to_owned(),
        description: "GitHub MCP server".to_owned(),
        instructions: Some("Pass repositories as owner/name.".to_owned()),
        pending: false,
    }
}

/// `bash`, which resolves to `{ output, exitCode }` in scripts.
fn bash() -> ToolRegistration {
    tool(
        "bash",
        "Run a command.",
        Extra {
            structured_output_schema: Some(
                obj([("output", str().into()), ("exitCode", num().into())]).into_value(),
            ),
            ..Extra::default()
        },
    )
}

/// An extension bringing `tools`, in `namespace` when given.
fn extension(
    name: &str,
    tools: Vec<ToolRegistration>,
    namespace: Option<ToolNamespace>,
) -> Arc<Extension> {
    let mut extension = Extension::new(name);
    extension.tools = Some(tools);
    extension.namespace = namespace;
    Arc::new(define_extension(extension))
}

mod code_mode_description_and_section {
    use super::*;

    #[test]
    fn keeps_the_tool_description_the_same_for_every_conversation() {
        let text = codemode_description(false);
        assert!(text.contains("`await tools.<name>(args)`"));
        assert!(text.contains("`return await api(...)`"));
        assert!(!text.contains("searchTools"));
        assert!(!text.contains("`models`"));
        assert!(codemode_description(true).contains("`models`"));
    }

    #[test]
    fn puts_a_tool_in_its_extension_s_namespace_the_first_extension_naming_a_tool_wins() {
        let issues = tool("list_issues", "List issues.", Extra::default());
        let shared = tool("read", "Read a file.", Extra::default());
        let coding_first = [
            extension("coding", vec![shared.clone()], None),
            extension(
                "github",
                vec![issues.clone(), shared.clone()],
                Some(github()),
            ),
        ];
        let map = namespaces_of(&coding_first);
        assert_eq!(map.get("list_issues").copied(), Some(&github()));
        // `read` came first from an extension without a namespace: ungrouped.
        assert!(!map.contains_key("read"));
        let github_first = [
            extension("github", vec![issues, shared.clone()], Some(github())),
            extension("coding", vec![shared], None),
        ];
        assert_eq!(
            namespaces_of(&github_first).get("read").copied(),
            Some(&github())
        );
    }

    #[test]
    fn groups_a_tool_in_the_section_under_the_first_extension_naming_it() {
        let issues = tool("list_issues", "List issues.", Extra::default());
        let shared = tool("read", "Read a file.", Extra::default());
        let namespaces = "Namespaces of tools scripts can call; a namespace is not a tool, api(\"<namespace>\") shows its tools:\n- mcp__github: GitHub MCP server";
        // `read` came first from an extension without a namespace: ungrouped.
        assert_eq!(
            codemode_section(
                SectionTools {
                    callable: &[issues.clone(), shared.clone()],
                    offered: &[],
                },
                &[
                    extension("coding", vec![shared.clone()], None),
                    extension(
                        "github",
                        vec![issues.clone(), shared.clone()],
                        Some(github()),
                    ),
                ],
                0,
            ),
            Some(format!("Tools scripts can call: read\n{namespaces}"))
        );
        assert_eq!(
            codemode_section(
                SectionTools {
                    callable: &[issues.clone(), shared.clone()],
                    offered: &[],
                },
                &[
                    extension("github", vec![issues, shared.clone()], Some(github())),
                    extension("coding", vec![shared], None),
                ],
                0,
            ),
            Some(namespaces.to_owned())
        );
    }

    #[test]
    fn puts_a_tool_in_its_own_namespace_over_its_extension_s_and_lists_the_tools_namespaces_too() {
        let slack = ToolNamespace {
            name: "mcp__slack".to_owned(),
            description: "Slack MCP server".to_owned(),
            instructions: None,
            pending: false,
        };
        let issues = tool(
            "list_issues",
            "List issues.",
            Extra {
                namespace: Some(github()),
                ..Extra::default()
            },
        );
        let channels = tool(
            "list_channels",
            "List channels.",
            Extra {
                namespace: Some(slack.clone()),
                ..Extra::default()
            },
        );
        let other = tool("other", "Another tool.", Extra::default());
        let extensions = [extension(
            "mcp",
            vec![issues.clone(), channels.clone(), other.clone()],
            Some(ToolNamespace {
                name: "mcp".to_owned(),
                description: "MCP".to_owned(),
                instructions: None,
                pending: false,
            }),
        )];
        let map = namespaces_of(&extensions);
        assert_eq!(map.get("list_issues").copied(), Some(&github()));
        assert_eq!(map.get("list_channels").copied(), Some(&slack));
        assert_eq!(
            map.get("other").map(|namespace| namespace.name.as_str()),
            Some("mcp")
        );
        let section = codemode_section(
            SectionTools {
                callable: &[issues, channels, other],
                offered: &[],
            },
            &extensions,
            0,
        )
        .unwrap();
        assert!(section.contains("- mcp__github: GitHub MCP server"));
        assert!(section.contains("- mcp__slack: Slack MCP server"));
    }

    #[test]
    fn lists_each_namespace_in_one_line_then_the_names_of_the_other_tools() {
        let read = tool("read", "Read a file.", Extra::default());
        let issues = tool("list_issues", "List issues.", Extra::default());
        let section = codemode_section(
            SectionTools {
                callable: &[read.clone(), issues.clone()],
                offered: &[],
            },
            &[
                extension("coding", vec![read], None),
                extension("github", vec![issues], Some(github())),
            ],
            0,
        )
        .unwrap();
        assert_eq!(
            section,
            "Tools scripts can call: read\nNamespaces of tools scripts can call; a namespace is not a tool, api(\"<namespace>\") shows its tools:\n- mcp__github: GitHub MCP server"
        );
    }

    #[test]
    fn with_a_budget_lists_ungrouped_tools_first_then_each_namespace_s_line_then_its_declarations()
    {
        let read = tool("read", "Read a file.", Extra::default());
        let issues = tool("list_issues", "List issues.", Extra::default());
        let section = codemode_section(
            SectionTools {
                callable: &[read.clone(), issues.clone()],
                offered: &[],
            },
            &[
                extension("coding", vec![read], None),
                extension("github", vec![issues], Some(github())),
            ],
            3000,
        )
        .unwrap();
        assert!(section.contains("### `read`\nRead a file."));
        assert!(section.contains("read(args: {"));
        assert!(section.contains("- mcp__github: GitHub MCP server"));
        // Instructions only through api() and describeNamespace().
        assert!(!section.contains("owner/name"));
        assert!(!section.contains("Tools scripts can call:"));
        assert!(section.find("### `read`").unwrap() < section.find("- mcp__github").unwrap());
        assert!(
            section.find("- mcp__github").unwrap() < section.find("### `list_issues`").unwrap()
        );
        assert!(section.contains("Promise<string>"));
    }

    #[test]
    fn starts_with_what_offered_tools_resolve_to_in_scripts_saying_nothing_of_those_that_resolve_to_text()
     {
        let read = tool("read", "Read a file.", Extra::default());
        let bash = bash();
        let extensions = [extension("coding", vec![read.clone(), bash.clone()], None)];
        let none: [ToolRegistration; 0] = [];
        assert_eq!(
            codemode_section(
                SectionTools {
                    callable: &none,
                    offered: &[read.clone(), bash],
                },
                &extensions,
                0,
            )
            .as_deref(),
            Some(
                "In scripts, the tools you are offered resolve to text, except: `tools.bash()` to `{ output, exitCode }`."
            )
        );
        assert_eq!(
            codemode_section(
                SectionTools {
                    callable: &none,
                    offered: &[read],
                },
                &extensions,
                0,
            ),
            None
        );
    }

    #[test]
    fn lists_a_namespace_without_tools_and_nothing_without_tools_and_namespaces() {
        let none: [ToolRegistration; 0] = [];
        let section = codemode_section(
            SectionTools {
                callable: &none,
                offered: &[],
            },
            &[extension("github", Vec::new(), Some(github()))],
            0,
        )
        .unwrap();
        assert!(section.contains("- mcp__github: GitHub MCP server"));
        assert_eq!(
            codemode_section(
                SectionTools {
                    callable: &none,
                    offered: &[],
                },
                &[extension("coding", Vec::new(), None)],
                3000,
            ),
            None
        );
    }

    #[test]
    fn keeps_the_section_identical_before_and_after_a_namespace_s_deferred_tools_appear() {
        let read = tool("read", "Read a file.", Extra::default());
        let before = codemode_section(
            SectionTools {
                callable: std::slice::from_ref(&read),
                offered: &[],
            },
            &[
                extension("coding", vec![read.clone()], None),
                extension("github", Vec::new(), Some(github())),
            ],
            0,
        );
        // The server connected: its tools are installed, deferred, and callable by scripts.
        let issues = tool(
            "list_issues",
            "List issues.",
            Extra {
                deferred: true,
                ..Extra::default()
            },
        );
        let extensions = [
            extension("coding", vec![read.clone()], None),
            extension("github", vec![issues], Some(github())),
        ];
        // The section's caller passes the non-deferred callable tools (deferred ones are found with api()).
        let after = codemode_section(
            SectionTools {
                callable: &[read],
                offered: &[],
            },
            &extensions,
            0,
        );
        assert_eq!(after, before);
    }

    #[test]
    fn lists_what_fits_the_budget_every_namespace_before_any_is_complete_with_no_counts_in_headings()
     {
        let github_tools: Vec<ToolRegistration> = (0..30)
            .map(|index| tool(&format!("tool{index}"), &"x".repeat(200), Extra::default()))
            .collect();
        let read = tool("read", "Read a file.", Extra::default());
        let extensions = [
            extension("coding", vec![read.clone()], None),
            extension("github", github_tools.clone(), Some(github())),
        ];
        let mut tools = vec![read];
        tools.extend(github_tools);
        let section = codemode_section(
            SectionTools {
                callable: &tools,
                offered: &[],
            },
            &extensions,
            400,
        )
        .unwrap();
        assert!(section.contains("### `read`"));
        assert!(section.contains("- mcp__github: GitHub MCP server"));
        assert!(!section.contains("tool29"));
        assert!(!section.contains("not listed)"));
    }

    #[tokio::test]
    async fn renders_the_section_from_the_conversation_s_extensions_and_callable_tools_into_the_system_prompt()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup
            .registry
            .install(Arc::new(create_codemode_extension(
                CodemodeToolOptions::new(Arc::new(
                    CodemodeSandbox::new(Default::default()).unwrap(),
                )),
            )))
            .unwrap();
        setup
            .registry
            .install(extension(
                "tools",
                vec![
                    tool("read", "Read a file.", Extra::default()),
                    bash(),
                    tool(
                        "grep",
                        "Search files.",
                        Extra {
                            callers: Some(vec![ToolCaller::Tools]),
                            ..Extra::default()
                        },
                    ),
                ],
                None,
            ))
            .unwrap();
        setup
            .registry
            .install(extension(
                "mcp:github",
                vec![
                    tool(
                        "list_issues",
                        "List issues.",
                        Extra {
                            callers: Some(vec![ToolCaller::Tools]),
                            ..Extra::default()
                        },
                    ),
                    tool(
                        "get_issue",
                        "Get an issue.",
                        Extra {
                            deferred: true,
                            ..Extra::default()
                        },
                    ),
                ],
                Some(github()),
            ))
            .unwrap();
        setup.faux.set_responses(vec![
            faux_assistant_message(faux_text("hi"), FauxAssistantMessageOptions::default()).into(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let input: SubmissionDraft =
            serde_json::from_value(json!({ "type": "input", "content": "go" })).unwrap();
        root.submit(input, &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let system = entries
            .iter()
            .find(|entry| entry.kind == "pi.system")
            .unwrap();
        let message = serde_json::to_value(&system.model.as_ref().unwrap()[0]).unwrap();
        let codemode = message["sections"]["codemode"].as_str().unwrap();
        assert_eq!(
            codemode,
            "<codemode>\nIn scripts, the tools you are offered resolve to text, except: `tools.bash()` to `{ output, exitCode }`.\nTools scripts can call: grep\nNamespaces of tools scripts can call; a namespace is not a tool, api(\"<namespace>\") shows its tools:\n- mcp__github: GitHub MCP server\n</codemode>"
        );
        // The model is offered `read` and `bash` already, but not what `bash` resolves to in scripts; deferred tools
        // are found with api(); `list_issues` is in its namespace; the code mode tool itself is not callable from
        // scripts.
        // The tool declaration carries the script grammar; pi-ai applies it only for models that support it.
        let tools = message["toolsAdded"].as_array().unwrap();
        let declared = tools
            .iter()
            .find(|candidate| candidate["name"] == "codemode")
            .unwrap();
        assert_eq!(
            declared.get("constrainedSampling"),
            Some(&json!({
                "type": "grammar",
                "variants": { "openai_lark": pi_durable_rs_codemode::CODEMODE_SOURCE_GRAMMAR },
            }))
        );
        harness.close(&context()).await.unwrap();
    }
}
