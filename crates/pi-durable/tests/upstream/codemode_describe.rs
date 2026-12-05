//! Port of packages/durable/test/codemode-describe.test.ts at upstream 0b251093e, with the app's patch change 1
//! (patches/ts/01-codemode-section.patch): `codemode_section` takes the names of the tools the model is offered, and
//! the patched cases assert what the patched TypeScript does.
//!
//! Deviations from upstream:
//! - `toBe` on a namespace from `namespacesOf()` compares the namespace by value; Rust's map holds clones.
//! - The system entry's model message is read as JSON, as upstream casts it.

use std::collections::HashSet;
use std::sync::Arc;

use futures::FutureExt;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, RegisterFauxProviderOptions, faux_assistant_message, faux_text,
};
use pi_codemode::CodemodeSandbox;
use pi_durable::codemode::codemode::{CodemodeToolOptions, create_codemode_extension};
use pi_durable::codemode::describe::{codemode_description, codemode_section, namespaces_of};
use pi_durable::harness::define::{define_extension, define_tool};
use pi_durable::harness::types::{
    Extension, SubmissionDraft, ToolCaller, ToolExecutionResult, ToolNamespace, ToolRegistration,
    ToolReturn,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_schema::builders::{obj, str};
use serde_json::json;

use crate::chat_support::{OpenChatOptions, all_entries, chat_setup, open_chat};
use crate::session_support::context;

/// `extra`: `Partial<ToolRegistration>`, the fields these tests set.
#[derive(Default)]
struct Extra {
    deferred: bool,
    callers: Option<Vec<ToolCaller>>,
}

fn tool(name: &str, description: &str, extra: Extra) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: obj([("path", str().description("File path").into())]).into_value(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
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
    }
}

/// The intro of the `codemode` section with the app's patch change 1.
const SECTION_INTRO: &str = "Every tool you are offered directly can also be called as `await tools.<name>(args)`, with the same arguments. It resolves to a string, or to an object where its declaration says so: `await describeTool(name)` shows the declaration. Below are the tools scripts can call that you are not offered directly. Find the ones not listed with `searchTools()`.";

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
        assert!(text.contains("`await tools.<name>({ ...args })`"));
        assert!(text.contains("searchTools(query"));
        assert!(text.contains(
            "The `codemode` section of the system prompt lists the tools scripts can call"
        ));
        assert!(!text.contains("`models`"));
        assert!(codemode_description(true).contains("`models`"));
    }

    #[test]
    fn puts_a_tool_in_its_extension_s_namespace_the_first_extension_naming_a_tool_wins() {
        let issues = tool("list_issues", "List issues.", Extra::default());
        let shared = tool("read", "Read a file.", Extra::default());
        let map = namespaces_of(&[
            extension("coding", vec![shared.clone()], None),
            extension(
                "github",
                vec![issues.clone(), shared.clone()],
                Some(github()),
            ),
        ]);
        assert_eq!(map.get("list_issues"), Some(&github()));
        // `read` came first from an extension without a namespace: ungrouped.
        assert!(!map.contains_key("read"));
        assert_eq!(
            namespaces_of(&[
                extension("github", vec![issues, shared.clone()], Some(github())),
                extension("coding", vec![shared], None),
            ])
            .get("read"),
            Some(&github())
        );
    }

    // patched: lists ungrouped tools first, then each namespace's heading and description, then its declarations: 01-codemode-section: codemodeSection takes the names of the offered tools, none here, and the section starts with the patch's intro
    #[test]
    fn lists_ungrouped_tools_first_then_each_namespace_s_heading_and_description_then_its_declarations()
     {
        let read = tool("read", "Read a file.", Extra::default());
        let issues = tool("list_issues", "List issues.", Extra::default());
        let section = codemode_section(
            &[read.clone(), issues.clone()],
            &HashSet::new(),
            &[
                extension("coding", vec![read], None),
                extension("github", vec![issues], Some(github())),
            ],
            3000.0,
        )
        .unwrap();
        assert!(section.starts_with(&format!("{SECTION_INTRO}\n\n### `read`")));
        assert!(section.contains("### `read`\nRead a file."));
        assert!(section.contains("read(args: {"));
        assert!(section.contains("## mcp__github\nGitHub MCP server"));
        // Instructions only through describeNamespace().
        assert!(!section.contains("owner/name"));
        assert!(section.find("### `read`").unwrap() < section.find("## mcp__github").unwrap());
        assert!(
            section.find("## mcp__github").unwrap() < section.find("### `list_issues`").unwrap()
        );
        assert!(section.contains("Promise<string>"));
    }

    // patched: lists a namespace without tools, and nothing without tools and namespaces: 01-codemode-section: codemodeSection takes the names of the offered tools, none here, and the section starts with the patch's intro
    #[test]
    fn lists_a_namespace_without_tools_and_nothing_without_tools_and_namespaces() {
        let none: [ToolRegistration; 0] = [];
        let section = codemode_section(
            &none,
            &HashSet::new(),
            &[extension("github", Vec::new(), Some(github()))],
            3000.0,
        )
        .unwrap();
        assert_eq!(
            section,
            format!("{SECTION_INTRO}\n\n## mcp__github\nGitHub MCP server")
        );
        assert!(section.contains("## mcp__github\nGitHub MCP server"));
        assert_eq!(
            codemode_section(
                &none,
                &HashSet::new(),
                &[extension("coding", Vec::new(), None)],
                3000.0
            ),
            None
        );
    }

    // patched: keeps the section identical before and after a namespace's (deferred) tools appear: 01-codemode-section: codemodeSection takes the names of the offered tools, none here, and the section starts with the patch's intro
    #[test]
    fn keeps_the_section_identical_before_and_after_a_namespace_s_deferred_tools_appear() {
        let read = tool("read", "Read a file.", Extra::default());
        let before = codemode_section(
            std::slice::from_ref(&read),
            &HashSet::new(),
            &[
                extension("coding", vec![read.clone()], None),
                extension("github", Vec::new(), Some(github())),
            ],
            3000.0,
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
        // The section's caller passes the non-deferred callable tools (deferred ones are found with searchTools()).
        let after = codemode_section(&[read], &HashSet::new(), &extensions, 3000.0);
        assert_eq!(after, before);
        assert!(after.unwrap().starts_with(SECTION_INTRO));
    }

    // patched: lists what fits the budget, every namespace before any is complete, with no counts in headings: 01-codemode-section: codemodeSection takes the names of the offered tools, none here, and the intro says to find unlisted tools with `searchTools()` in place of the not-listed line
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
        let section = codemode_section(&tools, &HashSet::new(), &extensions, 400.0).unwrap();
        assert!(section.contains("### `read`"));
        assert!(section.starts_with(SECTION_INTRO));
        assert!(!section.contains("Some tools are not listed"));
        assert!(section.contains("## mcp__github\nGitHub MCP server"));
        assert!(!section.contains("tool29"));
        assert!(!section.contains("not listed)"));
    }

    // patched: renders the section from the conversation's extensions and callable tools into the system prompt: 01-codemode-section: the model is offered `read` directly, so the section leaves it out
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
                vec![tool("read", "Read a file.", Extra::default())],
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
        // The model is offered `read` directly: a script calls it with the same arguments.
        assert!(codemode.contains(SECTION_INTRO), "{codemode}");
        assert!(!codemode.contains("### `read`"));
        assert!(codemode.contains("## mcp__github\nGitHub MCP server"));
        assert!(codemode.contains("### `list_issues`"));
        // Deferred tools are found with searchTools(), not listed.
        assert!(!codemode.contains("get_issue"));
        // The code mode tool itself is not callable from scripts.
        assert!(!codemode.contains("### `codemode`"));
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
                "variants": { "openai_lark": pi_codemode::CODEMODE_SOURCE_GRAMMAR },
            }))
        );
        harness.close(&context()).await.unwrap();
    }
}

/// The app's test of its patch change 1, from `server/test/toolDeclarations.ts` in the agent app (commit 4d01f8d08,
/// "Declare in the codemode section only the tools the model isn't offered directly"). Not an upstream case.
mod app_codemode_section {
    use futures::future::BoxFuture;
    use indexmap::IndexMap;
    use pi_ai::types::ModelThinkingLevel;
    use pi_durable::documents::AnyDocToken;
    use pi_durable::harness::types::{Agent, PromptInput};
    use pi_durable::types::{DocArgs, DocumentReader, EntryId, JsonObject};
    use pi_js::AbortReason;

    use super::*;

    /// Reads no document.
    struct NoReads;

    impl DocumentReader for NoReads {
        fn snapshot(
            &self,
            _token: &AnyDocToken,
            _args: DocArgs,
            _context: &chord::context::Context,
        ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
            async { Ok(None) }.boxed()
        }

        fn snapshot_as_of(
            &self,
            _token: &AnyDocToken,
            _args: DocArgs,
            _at: EntryId,
            _context: &chord::context::Context,
        ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
            async { Ok(None) }.boxed()
        }
    }

    /// The `codemode` section the code mode extension renders for an agent offered `tools`, whose scripts can call
    /// `callable`.
    async fn codemode_section_of(
        tools: Vec<ToolRegistration>,
        callable: Vec<ToolRegistration>,
        extensions: Vec<Arc<Extension>>,
    ) -> String {
        let codemode = create_codemode_extension(CodemodeToolOptions::new(Arc::new(
            CodemodeSandbox::new(Default::default()).unwrap(),
        )));
        let section = codemode
            .sections
            .unwrap()
            .into_iter()
            .find(|candidate| candidate.key == "codemode")
            .unwrap();
        let input = PromptInput {
            conversation_id: pi_durable::ids::id_from_number(1),
            agent: Agent {
                model: None,
                thinking_level: ModelThinkingLevel::Off,
                extensions,
                tools,
                callable,
                deferred: Vec::new(),
                sections: Vec::new(),
                instructions: None,
                cwd: None,
                max_turns: None,
                compaction: None,
                cache_retention: None,
            },
            env: None,
            shown: IndexMap::new(),
            read: Arc::new(NoReads),
        };
        (section.render)(input, context()).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn the_codemode_section_declares_only_the_tools_scripts_call_that_the_model_isn_t_offered_and_says_how_to_call_the_rest()
     {
        let direct = tool("direct_tool", "DIRECT", Extra::default());
        let script_only = tool(
            "script_tool",
            "SCRIPT-ONLY",
            Extra {
                callers: Some(vec![ToolCaller::Tools]),
                ..Extra::default()
            },
        );
        let deferred = tool(
            "deferred_tool",
            "DEFERRED",
            Extra {
                deferred: true,
                ..Extra::default()
            },
        );
        let server = extension(
            "mcp__server",
            vec![script_only.clone()],
            Some(ToolNamespace {
                name: "mcp__server".to_owned(),
                description: "The server".to_owned(),
                instructions: None,
            }),
        );
        let section = codemode_section_of(
            vec![direct.clone()],
            vec![direct.clone(), script_only, deferred.clone()],
            vec![extension("tools", vec![direct, deferred], None), server],
        )
        .await;
        assert!(
            section.starts_with(
                "Every tool you are offered directly can also be called as `await tools.<name>(args)`"
            ),
            "{section}"
        );
        assert!(section.contains("`await describeTool(name)` shows the declaration"));
        assert!(section.contains("with `searchTools()`"));
        assert!(section.contains("## mcp__server\nThe server\n\n### `script_tool`\nSCRIPT-ONLY"));
        assert!(
            !section.contains("DIRECT"),
            "a tool the model is offered isn't declared again"
        );
        assert!(
            !section.contains("DEFERRED"),
            "a deferred tool is left for searchTools()"
        );
    }
}
