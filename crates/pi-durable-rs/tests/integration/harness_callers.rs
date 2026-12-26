use std::collections::HashMap;
use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs::harness::agent::AGENT_DOC;
use pi_durable_rs::harness::define::define_tool;
use pi_durable_rs::harness::types::{
    AgentChange, Conversation, ModelToolsChange, NestedToolExecutionResult, SubmissionDraft,
    ToolCaller, ToolControl, ToolExecutionResult, ToolRegistration, ToolReturn, ToolsChange,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::types::{DocArgs, EntryQuery};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{AssistantMessage, StopReason, TextOrImageContent};
use pi_durable_rs_schema::builders::{Property, obj};
use serde_json::json;

use crate::chat_support::{ChatSetup, OpenChatOptions, chat_setup, open_chat};
use crate::harness_support::add_tool;
use crate::session_support::context;
use crate::task_support::TEST_TIMEOUT;

fn tool(name: &str) -> ToolRegistration {
    let text = format!("{name} ran");
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
        constrained_sampling: None,
        namespace: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        subject: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(move |_, _, _| {
            let text = text.clone();
            async move {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(
                        vec![TextOrImageContent::Text(
                            pi_durable_rs_ai::types::TextContent::new(text),
                        )]
                        .into(),
                    ),
                    ..Default::default()
                }))
            }
            .boxed()
        }),
        cancel: None,
    })
}

fn tool_with_callers(name: &str, callers: &[&str]) -> ToolRegistration {
    let mut each = tool(name);
    each.callers = Some(
        callers
            .iter()
            .map(|caller| serde_json::from_value(json!(caller)).expect("a caller"))
            .collect(),
    );
    each
}

fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn call(name: &str, id: Option<&str>) -> AssistantMessage {
    faux_assistant_message(
        faux_tool_call(
            name,
            Default::default(),
            FauxToolCallOptions {
                id: Some(id.unwrap_or("c1").to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// A tool that calls each of `names` as a nested call and records what it got back.
struct Prober {
    registration: ToolRegistration,
    received: Arc<Mutex<HashMap<String, NestedToolExecutionResult>>>,
}

fn prober(names: &[&str]) -> Prober {
    let received: Arc<Mutex<HashMap<String, NestedToolExecutionResult>>> = Arc::default();
    let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    let kept = received.clone();
    let mut registration = tool("probe");
    registration.execute = Arc::new(move |_args, api, call_context| {
        let names = names.clone();
        let received = kept.clone();
        async move {
            for name in names {
                let result = api
                    .execute_tool(&name, serde_json::json!({}), &call_context, None)
                    .await?;
                received.lock().insert(name, result);
            }
            Ok(ToolReturn::Result(ToolExecutionResult::default()))
        }
        .boxed()
    });
    Prober {
        registration,
        received,
    }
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

async fn callable(root: &dyn Conversation) -> Vec<String> {
    root.agent(&context())
        .await
        .unwrap()
        .callable
        .iter()
        .map(|each| each.name.clone())
        .collect()
}

fn setup_with(tools: &[ToolRegistration]) -> ChatSetup {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    for each in tools {
        add_tool(&setup.registry, each.clone(), None);
    }
    setup
}

async fn submit_and_wait(root: &dyn Conversation, content: &str) {
    let submission = root.submit(input(content), &context()).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, submission.wait(&context()))
        .await
        .expect("the submission settles")
        .unwrap();
}

fn first_code(result: Option<&NestedToolExecutionResult>) -> Option<String> {
    result?.diagnostics.first()?.code.clone()
}

fn model_tools(change: ModelToolsChange) -> AgentChange {
    AgentChange {
        model_tools: Some(Some(change)),
        ..Default::default()
    }
}

mod who_may_call_a_tool {
    use super::*;

    #[tokio::test]
    async fn offers_the_model_only_tools_it_may_call_and_lets_tools_call_only_tools_they_may_call()
    {
        let script = tool_with_callers("script", &["model"]);
        let hidden = tool_with_callers("hidden", &["tools"]);
        let both = tool("both");
        let probe = prober(&["script", "hidden", "both"]);
        let setup = setup_with(&[script, hidden, both, probe.registration.clone()]);
        setup
            .faux
            .set_responses(vec![call("probe", None).into(), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.as_ref();
        assert_eq!(offered(root).await, ["script", "both", "probe"]);
        assert_eq!(callable(root).await, ["hidden", "both", "probe"]);
        submit_and_wait(root, "go").await;
        let received = probe.received.lock().clone();
        assert_eq!(
            first_code(received.get("script")).as_deref(),
            Some("tool_unavailable")
        );
        for name in ["hidden", "both"] {
            let result = received.get(name).unwrap();
            assert!(!result.is_error);
            assert_eq!(result.structured_output, Some(json!(format!("{name} ran"))));
        }
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn tells_a_tool_who_called_it() {
        let seen: Arc<Mutex<Vec<ToolCaller>>> = Arc::default();
        let mut asked = tool("asked");
        asked.execute = Arc::new({
            let seen = seen.clone();
            move |_args, api, _context| {
                seen.lock().push(api.caller());
                async { Ok(ToolReturn::Result(ToolExecutionResult::default())) }.boxed()
            }
        });
        let probe = prober(&["asked"]);
        let setup = setup_with(&[asked, probe.registration]);
        setup.faux.set_responses(vec![
            call("asked", None).into(),
            call("probe", Some("c2")).into(),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(*seen.lock(), [ToolCaller::Model, ToolCaller::Tools]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn narrows_what_the_model_is_offered_with_modeltools_leaving_the_rest_callable_by_tools()
    {
        let read = tool("read");
        let bash = tool("bash");
        let probe = prober(&["read", "bash"]);
        let setup = setup_with(&[read, bash.clone(), probe.registration.clone()]);
        setup
            .faux
            .set_responses(vec![call("probe", None).into(), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (&opened.harness, opened.root.as_ref());
        root.configure(
            model_tools(ModelToolsChange::Exactly(vec![probe.registration.clone()])),
            &context(),
        )
        .await
        .unwrap();
        assert_eq!(offered(root).await, ["probe"]);
        assert_eq!(callable(root).await, ["read", "bash", "probe"]);
        submit_and_wait(root, "go").await;
        let received = probe.received.lock().clone();
        assert!(!received.get("read").unwrap().is_error);
        assert!(!received.get("bash").unwrap().is_error);

        root.configure(
            model_tools(ModelToolsChange::Edit {
                remove: Some(vec![bash]),
                add: None,
            }),
            &context(),
        )
        .await
        .unwrap();
        assert_eq!(offered(root).await, ["read", "probe"]);
        let stored = harness
            .snapshot(&AGENT_DOC.erased(), DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .map(|value| value.to_value());
        assert_eq!(
            stored.and_then(|value| value.get("modelTools").cloned()),
            Some(json!({ "remove": ["bash"] }))
        );
        root.configure(
            AgentChange {
                model_tools: Some(None),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        assert_eq!(offered(root).await, ["read", "bash", "probe"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_offers_a_tool_that_is_not_enabled_nor_lets_tools_call_it() {
        let read = tool("read");
        let bash = tool("bash");
        let probe = prober(&["bash"]);
        let setup = setup_with(&[read, bash.clone(), probe.registration.clone()]);
        setup
            .faux
            .set_responses(vec![call("probe", None).into(), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.as_ref();
        // modelTools cannot bring back what tools disabled.
        root.configure(
            AgentChange {
                tools: Some(Some(ToolsChange::Remove(vec![bash.clone()]))),
                model_tools: Some(Some(ModelToolsChange::Exactly(vec![
                    bash,
                    probe.registration.clone(),
                ]))),
                ..Default::default()
            },
            &context(),
        )
        .await
        .unwrap();
        assert_eq!(offered(root).await, ["probe"]);
        assert_eq!(callable(root).await, ["read", "probe"]);
        submit_and_wait(root, "go").await;
        assert_eq!(
            first_code(probe.received.lock().get("bash")).as_deref(),
            Some("tool_unavailable")
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_a_model_issued_call_of_a_tool_it_was_not_offered_as_unavailable() {
        let read = tool("read");
        let bash = tool("bash");
        let setup = setup_with(&[read.clone(), bash]);
        setup
            .faux
            .set_responses(vec![call("bash", None).into(), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.as_ref();
        root.configure(
            model_tools(ModelToolsChange::Exactly(vec![read])),
            &context(),
        )
        .await
        .unwrap();
        submit_and_wait(root, "go").await;
        let entries = root
            .entries(
                EntryQuery {
                    conversation_id: root.id(),
                    min_entry_id: None,
                    max_entry_id: None,
                    order: None,
                },
                100,
                None,
                &context(),
            )
            .await
            .unwrap();
        let result = entries
            .items
            .iter()
            .find(|entry| entry.kind == "pi.tool-result")
            .expect("a tool result entry");
        let model = pi_durable_rs_js::stringify(&serde_json::to_value(&result.model).unwrap());
        assert!(
            model.contains("Tool bash is not available"),
            "unexpected result {model}"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn applies_addtools_to_modeltools_too_so_the_model_is_offered_the_added_tools() {
        let extra = tool("extra");
        let mut grow = tool("grow");
        grow.execute = Arc::new(|_, _, _| {
            async {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(Vec::new().into()),
                    control: Some(ToolControl {
                        add_tools: Some(vec!["extra".to_owned()]),
                        ..Default::default()
                    }),
                    ..Default::default()
                }))
            }
            .boxed()
        });
        let setup = setup_with(&[extra, grow.clone()]);
        setup
            .faux
            .set_responses(vec![call("grow", None).into(), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (&opened.harness, opened.root.as_ref());
        root.configure(
            model_tools(ModelToolsChange::Exactly(vec![grow])),
            &context(),
        )
        .await
        .unwrap();
        submit_and_wait(root, "go").await;
        let stored = harness
            .snapshot(&AGENT_DOC.erased(), DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .map(|value| value.to_value());
        assert_eq!(
            stored.and_then(|value| value.get("modelTools").cloned()),
            Some(json!(["grow", "extra"]))
        );
        assert_eq!(offered(root).await, ["grow", "extra"]);
        harness.close(&context()).await.unwrap();
    }
}
