//! Port of packages/durable/test/tool-search.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream: the model messages of entries are read as JSON (`serde_json::to_value`), as upstream
//! casts them, and `expect.objectContaining` compares the fields it names.

use std::sync::Arc;

use futures::FutureExt;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{AssistantMessage, StopReason, TextContent, TextOrImageContent};
use pi_durable::harness::agent::AGENT_DOC;
use pi_durable::harness::define::{define_extension, define_tool};
use pi_durable::harness::types::{
    AgentChange, Conversation, ConversationCreateOptions, Extension, Harness, ModelToolsChange,
    SubmissionDraft, ToolControl, ToolExecutionResult, ToolRegistration, ToolReturn,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tool_search::create_tool_search_extension;
use pi_durable::types::{ConversationOwnership, DocArgs, EntryRecord};
use pi_schema::builders::{Property, num, obj, opt};
use serde_json::{Value, json};

use crate::chat_support::{ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat};
use crate::harness_support::add_tool;
use crate::session_support::context;

fn tool(name: &str, description: &str, deferred: bool) -> ToolRegistration {
    let text = format!("{name} ran");
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: obj([("number", opt(num().description("Issue number")).into())]).into_value(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred,
        output_limits: None,
        execute: Arc::new(move |_, _, _| {
            let text = text.clone();
            async move {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(vec![TextOrImageContent::Text(TextContent::new(text))].into()),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        }),
        cancel: None,
    })
}

fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn call(name: &str, args: Value, id: Option<&str>) -> FauxResponseStep {
    let Value::Object(args) = args else {
        panic!("arguments are an object");
    };
    let message: AssistantMessage = faux_assistant_message(
        faux_tool_call(
            name,
            args,
            FauxToolCallOptions {
                id: Some(id.unwrap_or("c1").to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    );
    message.into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn ownerless() -> ConversationCreateOptions {
    ConversationCreateOptions {
        ownership: ConversationOwnership::Ownerless,
        agent: None,
        init: None,
    }
}

/// `alpha`, the deferred `github_get_issue` and `github_list_repos`, then `omega`, and `tool_search` last.
fn setup() -> ChatSetup {
    let chat = chat_setup(RegisterFauxProviderOptions::default());
    add_tool(&chat.registry, tool("alpha", "Alpha tool", false), None);
    add_tool(
        &chat.registry,
        tool("github_get_issue", "Get a GitHub issue by number", true),
        None,
    );
    add_tool(
        &chat.registry,
        tool("github_list_repos", "List the repositories of a user", true),
        None,
    );
    add_tool(&chat.registry, tool("omega", "Omega tool", false), None);
    chat.registry
        .install(Arc::new(create_tool_search_extension()))
        .unwrap();
    chat
}

async fn offered(root: &dyn Conversation) -> Vec<String> {
    root.agent(&context())
        .await
        .unwrap()
        .tools
        .iter()
        .map(|each| each.name.clone())
        .collect()
}

async fn deferred(root: &dyn Conversation) -> Vec<String> {
    root.agent(&context())
        .await
        .unwrap()
        .deferred
        .iter()
        .map(|each| each.name.clone())
        .collect()
}

async fn submit_and_wait(root: &dyn Conversation, content: &str) {
    root.submit(input(content), &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
}

async fn entries_of(root: &dyn Conversation) -> Vec<EntryRecord> {
    all_entries(root, None).await.unwrap()
}

/// The stored `pi.agent` document's `modelTools`, `None` when absent.
async fn model_tools(harness: &dyn Harness, root: &dyn Conversation) -> Option<Value> {
    harness
        .snapshot(&AGENT_DOC.erased(), DocArgs::owned(root.id()), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
        .and_then(|value| value.get("modelTools").cloned())
}

/// The model messages of the `pi.system` entries, oldest first.
fn system_messages(entries: &[EntryRecord]) -> Vec<Value> {
    entries
        .iter()
        .filter(|entry| entry.kind == "pi.system")
        .map(|entry| serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap())
        .collect()
}

/// The names of a system message's `toolsAdded`, `None` when absent.
fn added_names(message: &Value) -> Option<Vec<String>> {
    message.get("toolsAdded").map(|added| {
        added
            .as_array()
            .unwrap()
            .iter()
            .map(|each| each["name"].as_str().unwrap().to_owned())
            .collect()
    })
}

fn tool_result_texts(entries: &[EntryRecord]) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| entry.kind == "pi.tool-result")
        .map(|entry| {
            let message = serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap();
            message["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item.get("text").and_then(Value::as_str).unwrap_or(""))
                .collect::<String>()
        })
        .collect()
}

mod deferred_tools_and_tool_search {
    use super::*;

    #[tokio::test]
    async fn offers_a_deferred_tool_only_once_tool_search_loads_it_by_appending_its_declaration() {
        let chat = setup();
        chat.faux.set_responses(vec![
            call(
                "tool_search",
                json!({ "query": "github issue", "limit": 1 }),
                None,
            ),
            call("github_get_issue", json!({ "number": 42 }), Some("c2")),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        assert_eq!(offered(root).await, ["alpha", "omega", "tool_search"]);
        assert_eq!(
            deferred(root).await,
            ["github_get_issue", "github_list_repos"]
        );
        // Deferred tools stay callable by other tools, such as code mode scripts.
        let callable: Vec<String> = root
            .agent(&context())
            .await
            .unwrap()
            .callable
            .iter()
            .map(|each| each.name.clone())
            .collect();
        assert!(callable.contains(&"github_get_issue".to_owned()));
        submit_and_wait(root, "go").await;
        let entries = entries_of(root).await;
        let texts = tool_result_texts(&entries);
        let (search, issue) = (&texts[0], &texts[1]);
        assert_eq!(
            search,
            "Loaded 1 tool. They are available from your next call:\n- github_get_issue: Get a GitHub issue by number"
        );
        assert_eq!(issue, "github_get_issue ran");
        assert_eq!(
            model_tools(harness.as_ref(), root).await,
            Some(json!({ "add": ["github_get_issue"] }))
        );
        assert_eq!(
            offered(root).await,
            ["alpha", "omega", "tool_search", "github_get_issue"]
        );
        // A later search sees only the tools not loaded yet.
        assert_eq!(deferred(root).await, ["github_list_repos"]);
        // The load appended the declaration: no tool was removed and declared again, so the cached prefix holds.
        let messages = system_messages(&entries);
        let (baseline, load) = (&messages[0], &messages[1]);
        assert_eq!(
            added_names(baseline).unwrap(),
            ["alpha", "omega", "tool_search"]
        );
        assert_eq!(added_names(load).unwrap(), ["github_get_issue"]);
        assert!(load.get("toolsRemoved").is_none());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn appends_each_loaded_tool_in_load_order_not_registry_order() {
        let chat = setup();
        chat.faux.set_responses(vec![
            call(
                "tool_search",
                json!({ "query": "repositories", "limit": 1 }),
                None,
            ),
            call(
                "tool_search",
                json!({ "query": "issue", "limit": 1 }),
                Some("c2"),
            ),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        submit_and_wait(root, "go").await;
        assert_eq!(
            offered(root).await,
            [
                "alpha",
                "omega",
                "tool_search",
                "github_list_repos",
                "github_get_issue"
            ]
        );
        let loads: Vec<Value> = system_messages(&entries_of(root).await)
            .into_iter()
            .skip(1)
            .collect();
        assert_eq!(
            loads.iter().map(added_names).collect::<Vec<_>>(),
            [
                Some(vec!["github_list_repos".to_owned()]),
                Some(vec!["github_get_issue".to_owned()])
            ]
        );
        assert!(
            loads
                .iter()
                .all(|message| message.get("toolsRemoved").is_none())
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_loads_by_name_unknown_and_non_deferred_names_change_nothing_remove_wins_and_a_load_lifts_it()
     {
        let chat = setup();
        let grow = define_tool(ToolRegistration {
            name: "grow".to_owned(),
            description: "grow".to_owned(),
            parameters: obj(Vec::<(String, Property)>::new()).into_value(),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|_, _, _| {
                async move {
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(Vec::new().into()),
                        control: Some(ToolControl {
                            add_tools: Some(vec![
                                "github_get_issue".to_owned(),
                                "alpha".to_owned(),
                                "ghost".to_owned(),
                            ]),
                            ..ToolControl::default()
                        }),
                        ..ToolExecutionResult::default()
                    }))
                }
                .boxed()
            }),
            cancel: None,
        });
        add_tool(&chat.registry, grow, None);
        chat.faux.set_responses(vec![
            call("grow", json!({}), None),
            done(),
            call("grow", json!({}), None),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        submit_and_wait(root, "go").await;
        assert_eq!(
            model_tools(harness.as_ref(), root).await,
            Some(json!({ "add": ["github_get_issue", "alpha", "ghost"] }))
        );
        assert_eq!(
            offered(root).await,
            ["alpha", "omega", "tool_search", "grow", "github_get_issue"]
        );
        // A name in both remove and add is not offered.
        let get_issue = root
            .agent(&context())
            .await
            .unwrap()
            .callable
            .into_iter()
            .find(|each| each.name == "github_get_issue")
            .unwrap();
        root.configure(
            AgentChange {
                model_tools: Some(Some(ModelToolsChange::Edit {
                    remove: Some(vec![get_issue.clone()]),
                    add: Some(vec![get_issue]),
                })),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
        assert!(!offered(root).await.contains(&"github_get_issue".to_owned()));
        // Loading it again drops it from remove.
        submit_and_wait(root, "again").await;
        assert_eq!(
            model_tools(harness.as_ref(), root).await,
            Some(json!({ "add": ["github_get_issue", "alpha", "ghost"] }))
        );
        assert!(offered(root).await.contains(&"github_get_issue".to_owned()));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_loaded_tool_when_its_extension_is_gone_for_a_while_and_appends_to_an_explicit_array()
     {
        let chat = setup();
        let issue = tool("github_get_issue", "Get a GitHub issue by number", true);
        chat.faux.set_responses(vec![
            call(
                "tool_search",
                json!({ "query": "github issue", "limit": 1 }),
                None,
            ),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        submit_and_wait(root, "go").await;
        // The server goes away: its extension is installed again without the tool.
        let mut gone = Extension::new("tool:github_get_issue");
        gone.tools = Some(Vec::new());
        chat.registry
            .install(Arc::new(define_extension(gone)))
            .unwrap();
        assert!(!offered(root).await.contains(&"github_get_issue".to_owned()));
        let mut back = Extension::new("tool:github_get_issue");
        back.tools = Some(vec![issue]);
        chat.registry
            .install(Arc::new(define_extension(back)))
            .unwrap();
        assert!(offered(root).await.contains(&"github_get_issue".to_owned()));
        // With an explicit array, a load appends to it as before.
        let tools = root.agent(&context()).await.unwrap().tools;
        let alpha = tools.iter().find(|each| each.name == "alpha").unwrap();
        let search = tools
            .iter()
            .find(|each| each.name == "tool_search")
            .unwrap();
        root.configure(
            AgentChange {
                model_tools: Some(Some(ModelToolsChange::Exactly(vec![
                    alpha.clone(),
                    search.clone(),
                ]))),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
        chat.faux.set_responses(vec![
            call(
                "tool_search",
                json!({ "query": "repositories", "limit": 1 }),
                None,
            ),
            done(),
        ]);
        submit_and_wait(root, "more").await;
        assert_eq!(
            model_tools(harness.as_ref(), root).await,
            Some(json!(["alpha", "tool_search", "github_list_repos"]))
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_loaded_tools_per_branch_and_in_the_baseline_after_a_reset() {
        let chat = setup();
        chat.faux.set_responses(vec![
            call(
                "tool_search",
                json!({ "query": "github issue", "limit": 1 }),
                None,
            ),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        submit_and_wait(root, "go").await;
        let entries = entries_of(root).await;
        let before = root
            .fork(entries[0].id, ownerless(), &context())
            .await
            .unwrap();
        let after = root
            .fork(entries.last().unwrap().id, ownerless(), &context())
            .await
            .unwrap();
        assert!(
            !offered(before.as_ref())
                .await
                .contains(&"github_get_issue".to_owned())
        );
        assert!(
            offered(after.as_ref())
                .await
                .contains(&"github_get_issue".to_owned())
        );
        root.reset(None, &context()).await.unwrap();
        chat.faux.set_responses(vec![done()]);
        submit_and_wait(root, "fresh").await;
        let baseline = system_messages(&entries_of(root).await).pop().unwrap();
        assert_eq!(
            added_names(&baseline).unwrap(),
            ["alpha", "omega", "tool_search", "github_get_issue"]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11803
    #[tokio::test]
    async fn finds_a_tool_by_a_parameter_description_behind_a_local_reference_and_not_by_unreferenced_definitions()
     {
        let chat = setup();
        let mut ledger = tool("ledger_inspect", "Inspect records", true);
        ledger.parameters = json!({
            "type": "object",
            "properties": { "options": { "$ref": "#/$defs/options" } },
            "$defs": {
                "options": { "type": "object", "properties": { "mode": { "type": "string", "description": "reconciliation" } } },
                "unused": { "description": "forecast" },
            },
        });
        add_tool(&chat.registry, ledger, None);
        chat.faux.set_responses(vec![
            call("tool_search", json!({ "query": "forecast" }), None),
            call(
                "tool_search",
                json!({ "query": "reconciliation" }),
                Some("c2"),
            ),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        submit_and_wait(root, "go").await;
        assert_eq!(
            tool_result_texts(&entries_of(root).await),
            [
                "No matching tools found.",
                "Loaded 1 tool. They are available from your next call:\n- ledger_inspect: Inspect records",
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn finds_nothing_for_an_unrelated_query_and_loads_nothing() {
        let chat = setup();
        chat.faux.set_responses(vec![
            call("tool_search", json!({ "query": "weather forecast" }), None),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root.as_ref());
        submit_and_wait(root, "go").await;
        assert_eq!(
            tool_result_texts(&entries_of(root).await),
            ["No matching tools found."]
        );
        assert_eq!(model_tools(harness.as_ref(), root).await, None);
        harness.close(&context()).await.unwrap();
    }
}
