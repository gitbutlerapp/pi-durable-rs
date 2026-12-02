//! Port of packages/durable/test/harness-tools.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `${call.arguments.text}!` is [`js_template`], which writes a value as a JavaScript template does.
//! - Temporary directories are `tempfile` directories, removed when the test ends.
//! - Documents, task inputs, and diagnostics are compared as JSON, so `undefined` is an absent member or `null` in a
//!   list.
//! - `toBe` on the models view is `Arc::ptr_eq`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use chord::context::Context;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::models::Models;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxDeferredOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{
    AssistantContent, AssistantMessage, Message, StopReason, SystemMessage, TextContent,
    TextOrImageContent, ToolResultMessage,
};
use pi_durable::entries::TOOL_RESULT_ENTRY;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable::env::{ExecutionEnv, ShellOutputSkip, ShellOutputWindow};
use pi_durable::harness::agent::{AGENT_DOC, configure};
use pi_durable::harness::define::{define_extension, define_tool, hook, section};
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::tool::TOOL_TASK;
use pi_durable::harness::types::{
    AgentChange, BeforeRequest, BeforeToolDecision, CommitValue, Conversation,
    ConversationCreateOptions, EnvBuilder, Extension, ExtensionsChange, GenerationHooks, Harness,
    HookApi, ModelRef, OutputChunk, OutputRetain, PartialProgressPolicy, ProviderPayload,
    SubmissionDraft, ToolControl, ToolExecute, ToolExecutionApi, ToolExecutionMode,
    ToolExecutionResult, ToolHooks, ToolOutputLimits, ToolRegistration, ToolReturn,
    ToolTaskOptions, ToolsChange, UserInput, YieldHookResult, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::tools::bash::create_bash_tool;
use pi_durable::tools::edit::create_edit_tool;
use pi_durable::tools::read::create_read_tool;
use pi_durable::types::{
    ConversationOwnership, DocArgs, EntryDraft, EntryRecord, ROOT_CONVERSATION_ID, Session, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, TaskRuntime, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{obj, opt, str};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatEnv, ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of,
};
use crate::harness_support::{Installed, add_hooks, add_task, add_tool};
use crate::session_support::{assert_match_object, context, message, plain_error};
use crate::task_support::{aborted, deferred};

fn parameters() -> JsonValue {
    obj([("text", opt(str()).into())]).into_value()
}

/// `execute` as a closure returning a future.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

/// An `execute` that returns `result`, read from JSON.
fn returning(result: JsonValue) -> ToolExecute {
    execute(move |_, _, _| {
        let result = ret(result.clone());
        async move { result }
    })
}

/// A tool result read from JSON.
fn ret(result: JsonValue) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(
        serde_json::from_value(result).expect("a tool result"),
    ))
}

fn tool(
    name: &str,
    execute: ToolExecute,
    extra: impl FnOnce(&mut ToolRegistration),
) -> ToolRegistration {
    let mut registration = ToolRegistration {
        name: name.to_owned(),
        description: format!("The {name} tool"),
        parameters: parameters(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute,
        cancel: None,
    };
    extra(&mut registration);
    define_tool(registration)
}

fn no_extra(_: &mut ToolRegistration) {}

fn sequential(registration: &mut ToolRegistration) {
    registration.execution_mode = Some(ToolExecutionMode::Sequential);
}

fn limits(limits: ToolOutputLimits) -> impl FnOnce(&mut ToolRegistration) {
    move |registration| registration.output_limits = Some(limits)
}

/// A tool-calling answer with one call per `(name, args, id)`.
fn calls_message(list: &[(&str, JsonValue, &str)]) -> AssistantMessage {
    let content: Vec<AssistantContent> = list
        .iter()
        .map(|(name, args, id)| {
            faux_tool_call(
                *name,
                args.as_object().expect("arguments are an object").clone(),
                FauxToolCallOptions {
                    id: Some((*id).to_owned()),
                },
            )
            .into()
        })
        .collect();
    faux_assistant_message(
        content,
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
}

fn calls(list: &[(&str, JsonValue, &str)]) -> FauxResponseStep {
    calls_message(list).into()
}

fn done_message() -> AssistantMessage {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default())
}

#[allow(non_snake_case)]
fn DONE() -> FauxResponseStep {
    done_message().into()
}

fn answer(text: &str) -> FauxResponseStep {
    faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// What `prepare` of [`run`] does with the opened Harness and root before the input is submitted.
type Prepare =
    Box<dyn FnOnce(Arc<dyn Harness>, Arc<dyn Conversation>) -> BoxFuture<'static, ()> + Send>;

fn prepare<F, Fut>(f: F) -> Option<Prepare>
where
    F: FnOnce(Arc<dyn Harness>, Arc<dyn Conversation>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Some(Box::new(move |harness, root| f(harness, root).boxed()))
}

/// What [`run`] returns.
struct Ran {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    entries: Vec<EntryRecord>,
    status: String,
}

async fn submit_and_wait(root: &dyn Conversation, content: &str) -> JsonValue {
    let submission = root.submit(input(content), &context()).await.unwrap();
    serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap()
}

async fn run(
    setup: &ChatSetup,
    responses: Vec<FauxResponseStep>,
    prepare: Option<Prepare>,
    options: OpenChatOptions,
) -> Ran {
    setup.faux.set_responses(responses);
    let opened = open_chat(Arc::new(MemoryStorage::new()), setup, options)
        .await
        .unwrap();
    if let Some(prepare) = prepare {
        prepare(opened.harness.clone(), opened.root.clone()).await;
    }
    let settled = submit_and_wait(opened.root.as_ref(), "go").await;
    let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
    Ran {
        harness: opened.harness,
        root: opened.root,
        entries,
        status: settled["status"].as_str().unwrap_or_default().to_owned(),
    }
}

async fn run_simple(setup: &ChatSetup, responses: Vec<FauxResponseStep>) -> Ran {
    run(setup, responses, None, OpenChatOptions::default()).await
}

fn results(entries: &[EntryRecord]) -> Vec<ToolResultMessage> {
    entries
        .iter()
        .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
        .map(
            |entry| match entry.model.as_ref().and_then(|model| model.first()) {
                Some(Message::ToolResult(result)) => result.clone(),
                other => panic!("a tool result, got {other:?}"),
            },
        )
        .collect()
}

/// The results by call ID.
fn by_id(entries: &[EntryRecord]) -> HashMap<String, ToolResultMessage> {
    results(entries)
        .into_iter()
        .map(|result| (result.tool_call_id.clone(), result))
        .collect()
}

fn result_text(message: &ToolResultMessage) -> String {
    message
        .content
        .iter()
        .map(|item| match item {
            TextOrImageContent::Text(text) => text.text.to_string(),
            TextOrImageContent::Image(_) => "[image]".to_owned(),
            TextOrImageContent::Unknown(value) => format!(
                "[{}]",
                value.get("type").and_then(JsonValue::as_str).unwrap_or("")
            ),
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn text_output(text: &str) -> Option<Arc<Vec<TextOrImageContent>>> {
    Some(Arc::new(vec![TextOrImageContent::Text(TextContent::new(
        text.to_owned(),
    ))]))
}

fn empty_result() -> ToolReturn {
    ToolReturn::Result(ToolExecutionResult {
        output: Some(Vec::new().into()),
        ..Default::default()
    })
}

fn system_of(entry: &EntryRecord) -> SystemMessage {
    match entry.model.as_ref().and_then(|model| model.first()) {
        Some(Message::System(system)) => system.clone(),
        other => panic!("a system message, got {other:?}"),
    }
}

fn last_system(entries: &[EntryRecord]) -> SystemMessage {
    system_of(
        entries
            .iter()
            .rfind(|entry| entry.kind == "pi.system")
            .expect("a system entry"),
    )
}

/// The diagnostic codes of a result entry's data as JSON, `null` for one without a code.
fn entry_codes(entry: &EntryRecord) -> JsonValue {
    JsonValue::Array(
        entry
            .data
            .as_ref()
            .and_then(|data| data.get("diagnostics"))
            .and_then(JsonValue::as_array)
            .map(|diagnostics| {
                diagnostics
                    .iter()
                    .map(|diagnostic| diagnostic.get("code").cloned().unwrap_or(JsonValue::Null))
                    .collect()
            })
            .unwrap_or_default(),
    )
}

fn setup() -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions::default())
}

fn tools(change: Option<ToolsChange>) -> AgentChange {
    AgentChange {
        tools: Some(change),
        ..AgentChange::default()
    }
}

async fn live(
    harness: &dyn Harness,
    conversation: pi_durable::types::ConversationId,
) -> Option<JsonValue> {
    harness
        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(conversation), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

async fn agent_doc(
    harness: &dyn Harness,
    conversation: pi_durable::types::ConversationId,
) -> Option<JsonValue> {
    harness
        .snapshot(
            &AGENT_DOC.erased(),
            DocArgs::owned(conversation),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// `harness.commit((tx) => tx.scanTasks({ conversationId }, 20), context)`.
async fn scan_tasks(
    harness: &dyn Harness,
    conversation: pi_durable::types::ConversationId,
) -> Vec<TaskRecord> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(
            Box::new(move |tx: &dyn Tx| {
                async move {
                    Ok(tx
                        .scan_tasks(
                            TaskQuery {
                                conversation_id: Some(conversation),
                                ..TaskQuery::default()
                            },
                            20,
                            None,
                        )
                        .await?
                        .items)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap()
}

fn sleep_ms(ms: u64) -> tokio::time::Sleep {
    tokio::time::sleep(Duration::from_millis(ms))
}

/// A value as a JavaScript template literal writes it.
fn js_template(value: Option<&JsonValue>) -> String {
    match value {
        None => "undefined".to_owned(),
        Some(JsonValue::String(text)) => text.clone(),
        Some(JsonValue::Object(_)) => "[object Object]".to_owned(),
        Some(other) => pi_js::stringify(other),
    }
}

fn messages_of(reports: &[AbortReason]) -> Vec<String> {
    reports.iter().map(message).collect()
}

mod tool_round {
    use super::*;

    #[tokio::test]
    async fn runs_input_tool_call_tool_result_and_answer_and_settles_the_input() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "echo",
                execute(|args, _, _| async move {
                    ret(json!({
                        "output": [{ "type": "text", "text": format!("echo {}", js_template(args.get("text"))) }],
                    }))
                }),
                no_extra,
            ),
            None,
        );
        let Ran {
            harness,
            root,
            entries,
            status,
        } = run_simple(
            &setup,
            vec![calls(&[("echo", json!({ "text": "hi" }), "c1")]), DONE()],
        )
        .await;
        assert_eq!(status, "done");
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            [
                "pi.user",
                "pi.system",
                "pi.assistant",
                "pi.tool-result",
                "pi.assistant"
            ]
        );
        let system = system_of(&entries[1]);
        let added = system.tools_added.expect("tools added");
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].name, "echo");
        assert_eq!(added[0].description, "The echo tool");
        assert!(added[0].parameters.is_object());
        assert!(added[0].constrained_sampling.is_none());
        let result = results(&entries).remove(0);
        assert_match_object(
            &serde_json::to_value(&result).unwrap(),
            &json!({ "toolCallId": "c1", "toolName": "echo", "isError": false }),
        );
        assert_eq!(result_text(&result), "echo hi");
        assert!(TOOL_RESULT_ENTRY.is(Some(&entries[3])));
        assert_eq!(entries[3].data, Some(json!({ "diagnostics": [] })));
        assert!(entries[3].by_task_id.is_some());
        // The second request sees the tool result right after its call.
        assert_eq!(setup.faux.state.lock().call_count, 2);
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    // #10395
    #[tokio::test]
    async fn gives_tools_and_hooks_the_harness_s_models() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<Arc<dyn Models>>>> = Arc::default();
        {
            let seen = seen.clone();
            add_tool(
                &setup.registry,
                tool(
                    "echo",
                    execute(move |_, api, _| {
                        seen.lock().push(api.models());
                        async { Ok(empty_result()) }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(move |_call, api, _| {
                        seen.lock().push(api.models());
                        async { Ok(None) }.boxed()
                    })),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        let Ran {
            harness, status, ..
        } = run_simple(&setup, vec![calls(&[("echo", json!({}), "c1")]), DONE()]).await;
        assert_eq!(status, "done");
        // One view of the host's Models that adds the Harness identity, shared by tools and hooks.
        let seen = seen.lock().clone();
        assert_eq!(seen.len(), 2);
        assert!(Arc::ptr_eq(&seen[0], &seen[1]));
        let providers = seen[0].get_providers();
        let expected = setup.models.get_providers();
        assert_eq!(providers.len(), expected.len());
        for (provider, expected) in providers.iter().zip(&expected) {
            assert!(Arc::ptr_eq(provider, expected));
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_calls_to_tools_the_request_did_not_offer_through_a_flagged_tool_task() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool("echo", returning(json!({ "output": [] })), no_extra),
            None,
        );
        let Ran {
            harness,
            root,
            entries,
            status,
        } = run_simple(
            &setup,
            vec![
                calls(&[("ghost", json!({}), "c1"), ("echo", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        assert_eq!(status, "done");
        let results = results(&entries);
        let (ghost, echo) = (&results[0], &results[1]);
        assert_match_object(
            &serde_json::to_value(ghost).unwrap(),
            &json!({ "toolCallId": "c1", "isError": true }),
        );
        assert_eq!(
            result_text(ghost),
            "<harness>\n[error] Tool ghost is not available\n</harness>"
        );
        assert_match_object(
            &serde_json::to_value(echo).unwrap(),
            &json!({ "toolCallId": "c2", "isError": false }),
        );
        let ghost_entry = entries
            .iter()
            .find(|entry| {
                TOOL_RESULT_ENTRY.is(Some(entry))
                    && matches!(
                        entry.model.as_ref().and_then(|model| model.first()),
                        Some(Message::ToolResult(result)) if result.tool_call_id == "c1"
                    )
            })
            .expect("the ghost's result");
        assert_eq!(
            ghost_entry.data,
            Some(json!({
                "diagnostics": [
                    { "severity": "error", "code": "tool_unavailable", "message": "Tool ghost is not available" },
                ],
            }))
        );
        // #11043: the unoffered call has its own task, so `afterTool` and `control` apply to it as to any call.
        let tasks = scan_tasks(harness.as_ref(), root.id()).await;
        let inputs: Vec<JsonValue> = tasks
            .iter()
            .filter(|task| task.kind == "pi.tool")
            .map(|task| task.input.clone())
            .collect();
        assert_eq!(inputs.len(), 2);
        assert!(
            inputs
                .iter()
                .any(|input| input["callId"] == "c1" && input["unoffered"] == true)
        );
        assert!(inputs.iter().any(|input| input.get("unoffered").is_none()));
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn never_runs_a_tool_the_request_did_not_offer_even_when_the_agent_has_it() {
        let setup = setup();
        let ran = Arc::new(AtomicUsize::new(0));
        {
            let ran = ran.clone();
            add_tool(
                &setup.registry,
                tool(
                    "hidden",
                    execute(move |_, _, _| {
                        ran.fetch_add(1, Ordering::SeqCst);
                        async { Ok(empty_result()) }
                    }),
                    |registration| registration.deferred = true,
                ),
                None,
            );
        }
        let Ran {
            harness,
            entries,
            status,
            ..
        } = run_simple(&setup, vec![calls(&[("hidden", json!({}), "c1")]), DONE()]).await;
        assert_eq!(status, "done");
        assert_eq!(ran.load(Ordering::SeqCst), 0);
        assert_eq!(
            result_text(&results(&entries)[0]),
            "<harness>\n[error] Tool hidden is not available\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_a_call_to_a_tool_deactivated_after_preparation_with_tool_unavailable() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let seen = seen.clone();
            add_tool(
                &setup.registry,
                tool(
                    "echo",
                    execute(move |_, _, _| {
                        seen.lock().push("ran".to_owned());
                        async { Ok(empty_result()) }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        let root_cell: Arc<OnceLock<Arc<dyn Conversation>>> = Arc::default();
        let deactivate = {
            let root_cell = root_cell.clone();
            FauxResponseStep::async_factory(move |_, _, _, _| {
                let root = root_cell.get().expect("the root").clone();
                async move {
                    root.configure(tools(Some(ToolsChange::Exactly(Vec::new()))), &context())
                        .await
                        .unwrap();
                    Ok(calls_message(&[("echo", json!({}), "c1")]))
                }
            })
        };
        let result = run(
            &setup,
            vec![deactivate, DONE()],
            prepare(move |_harness, conversation| {
                let _ = root_cell.set(conversation);
                async {}
            }),
            OpenChatOptions::default(),
        )
        .await;
        assert!(seen.lock().is_empty());
        assert_eq!(
            result_text(&results(&result.entries)[0]),
            "<harness>\n[error] Tool echo is not available\n</harness>"
        );
        // The next preparation removes it.
        assert_eq!(
            serde_json::to_value(last_system(&result.entries).tools_removed).unwrap(),
            json!([{ "name": "echo" }])
        );
        result.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn removes_unregistered_active_tools_from_the_offer_and_adds_them_back_after_re_registration()
     {
        let setup = setup();
        let echo = tool("echo", returning(json!({ "output": [] })), no_extra);
        let registration = add_tool(&setup.registry, echo.clone(), None);
        let first = run_simple(&setup, vec![DONE()]).await;
        registration.dispose();
        setup
            .faux
            .set_responses(vec![calls(&[("echo", json!({}), "c1")]), DONE()]);
        let second = submit_and_wait(first.root.as_ref(), "again").await;
        assert_eq!(second["status"], "done");
        let entries = all_entries(first.root.as_ref(), None).await.unwrap();
        let removal = last_system(&entries);
        assert_eq!(
            serde_json::to_value(removal.tools_removed).unwrap(),
            json!([{ "name": "echo" }])
        );
        assert!(results(&entries)[0].is_error);
        // The stored agent is not rewritten; the tool is only not resolved.
        assert!(first.root.agent(&context()).await.unwrap().tools.is_empty());

        add_tool(&setup.registry, echo, None);
        setup.faux.set_responses(vec![DONE()]);
        submit_and_wait(first.root.as_ref(), "back").await;
        let entries = all_entries(first.root.as_ref(), None).await.unwrap();
        let addition = last_system(&entries);
        assert_eq!(
            addition
                .tools_added
                .unwrap_or_default()
                .iter()
                .map(|declared| declared.name.as_str())
                .collect::<Vec<_>>(),
            ["echo"]
        );
        first.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn produces_tool_unavailable_when_the_implementation_is_unregistered_before_its_task_runs()
     {
        let setup = setup();
        let second: Arc<OnceLock<Installed>> = Arc::default();
        {
            let second = second.clone();
            add_tool(
                &setup.registry,
                tool(
                    "first",
                    execute(move |_, _, _| {
                        second.get().expect("the second tool").dispose();
                        async { Ok(empty_result()) }
                    }),
                    sequential,
                ),
                None,
            );
        }
        let _ = second.set(add_tool(
            &setup.registry,
            tool(
                "second",
                returning(json!({ "output": [{ "type": "text", "text": "ran" }] })),
                no_extra,
            ),
            None,
        ));
        let Ran {
            harness,
            entries,
            status,
            ..
        } = run_simple(
            &setup,
            vec![
                calls(&[("first", json!({}), "c1"), ("second", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        assert_eq!(status, "done");
        let late = &results(&entries)[1];
        assert_eq!(
            result_text(late),
            "<harness>\n[error] Tool second is not available\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_the_execution_mode_when_a_round_starts_and_keeps_it_for_the_round() {
        let setup = setup();
        let events: Arc<Mutex<Vec<String>>> = Arc::default();
        let slow = |name: &'static str| {
            let events = events.clone();
            let settings = setup.settings.clone();
            execute(move |_, _, _| {
                let events = events.clone();
                let settings = settings.clone();
                async move {
                    events.lock().push(format!("start {name}"));
                    // Changed after the round started: not seen by this round.
                    settings.lock().tool_execution = Some(ToolExecutionMode::Parallel);
                    sleep_ms(20).await;
                    events.lock().push(format!("end {name}"));
                    Ok(empty_result())
                }
            })
        };
        add_tool(&setup.registry, tool("a", slow("a"), no_extra), None);
        add_tool(&setup.registry, tool("b", slow("b"), no_extra), None);
        // Changed while the model request runs: the round that follows uses it.
        let request = {
            let settings = setup.settings.clone();
            FauxResponseStep::factory(move |_, _, _, _| {
                settings.lock().tool_execution = Some(ToolExecutionMode::Sequential);
                Ok(calls_message(&[
                    ("a", json!({}), "c1"),
                    ("b", json!({}), "c2"),
                ]))
            })
        };
        let Ran { harness, .. } = run_simple(&setup, vec![request, DONE()]).await;
        assert_eq!(
            events.lock().clone(),
            ["start a", "end a", "start b", "end b"]
        );
        harness.close(&context()).await.unwrap();
    }

    async fn trace(setup: ChatSetup) -> Vec<String> {
        let events: Arc<Mutex<Vec<String>>> = Arc::default();
        let slow = |name: &'static str| {
            let events = events.clone();
            execute(move |_, _, _| {
                let events = events.clone();
                async move {
                    events.lock().push(format!("start {name}"));
                    sleep_ms(20).await;
                    events.lock().push(format!("end {name}"));
                    Ok(empty_result())
                }
            })
        };
        if setup.registry.snapshot().extension("tool:a").is_none() {
            add_tool(&setup.registry, tool("a", slow("a"), no_extra), None);
        }
        if setup.registry.snapshot().extension("tool:b").is_none() {
            add_tool(&setup.registry, tool("b", slow("b"), no_extra), None);
        }
        let result = run_simple(
            &setup,
            vec![
                calls(&[("a", json!({}), "c1"), ("b", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        result.harness.close(&context()).await.unwrap();
        events.lock().clone()
    }

    #[tokio::test]
    async fn runs_a_round_in_parallel_by_default_and_sequentially_when_configured_or_required_by_a_tool()
     {
        assert_eq!(trace(super::setup()).await[..2], ["start a", "start b"]);
        let configured = super::setup();
        configured.settings.lock().tool_execution = Some(ToolExecutionMode::Sequential);
        let sequential = trace(configured).await;
        assert_eq!(sequential, ["start a", "end a", "start b", "end b"]);
        let per_tool = super::setup();
        let events: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let events = events.clone();
            add_tool(
                &per_tool.registry,
                tool(
                    "a",
                    execute(move |_, _, _| {
                        let events = events.clone();
                        async move {
                            sleep_ms(20).await;
                            events.lock().push("a".to_owned());
                            Ok(empty_result())
                        }
                    }),
                    super::sequential,
                ),
                None,
            );
        }
        {
            let events = events.clone();
            add_tool(
                &per_tool.registry,
                tool(
                    "b",
                    execute(move |_, _, _| {
                        events.lock().push("b".to_owned());
                        async { Ok(empty_result()) }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        let result = run_simple(
            &per_tool,
            vec![
                calls(&[("a", json!({}), "c1"), ("b", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        let tasks = scan_tasks(result.harness.as_ref(), result.root.id()).await;
        let mut tools: Vec<&TaskRecord> =
            tasks.iter().filter(|task| task.kind == "pi.tool").collect();
        tools.sort_by_key(|task| task.id);
        // The generation owns both tools and creates the second only after the first ended.
        let generation = tasks
            .iter()
            .find(|task| task.kind == "pi.generation")
            .expect("a generation");
        assert_eq!(
            tools.iter().map(|task| task.owner).collect::<Vec<_>>(),
            [Some(generation.id), Some(generation.id)]
        );
        assert_eq!(events.lock().clone(), ["a", "b"]);
        result.harness.close(&context()).await.unwrap();
    }
}

fn diagnostic(value: JsonValue) -> pi_durable::harness::types::ToolDiagnostic {
    serde_json::from_value(value).expect("a diagnostic")
}

/// A `beforeTool` handler.
fn before_tool<F, Fut>(f: F) -> Option<pi_durable::harness::types::BeforeToolHook>
where
    F: Fn(pi_durable::harness::types::ToolHookCall, Arc<dyn HookApi>, Context) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Result<Option<BeforeToolDecision>, AbortReason>> + Send + 'static,
{
    Some(Arc::new(move |call, api, call_context| {
        f(call, api, call_context).boxed()
    }))
}

/// An `afterTool` handler.
fn after_tool<F, Fut>(f: F) -> Option<pi_durable::harness::types::AfterToolHook>
where
    F: Fn(
            pi_durable::harness::types::ToolHookCall,
            ToolExecutionResult,
            Arc<dyn HookApi>,
            Context,
        ) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Result<Option<ToolExecutionResult>, AbortReason>> + Send + 'static,
{
    Some(Arc::new(move |call, result, api, call_context| {
        f(call, result, api, call_context).boxed()
    }))
}

fn block(reason: &str) -> Option<BeforeToolDecision> {
    Some(BeforeToolDecision {
        block: Some(reason.to_owned()),
        ..Default::default()
    })
}

mod tool_results {
    use super::*;

    #[tokio::test]
    async fn uses_retained_output_and_the_last_details_when_the_result_omits_them_with_diagnostics_in_order()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "log",
                execute(|_, api, _| async move {
                    api.output(OutputChunk::Text("line 1\n"), None)?;
                    api.output(OutputChunk::Bytes("line 2\nline 3\n".as_bytes()), None)?;
                    api.diagnostic(diagnostic(
                        json!({ "severity": "info", "message": "from api" }),
                    ))?;
                    api.details(json!({ "step": 1 }), &context()).await?;
                    api.details(json!({ "step": 2 }), &context()).await?;
                    ret(
                        json!({ "diagnostics": [{ "severity": "warn", "message": "from result" }] }),
                    )
                }),
                limits(ToolOutputLimits {
                    max_lines: Some(2.0),
                    ..Default::default()
                }),
            ),
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("log", json!({}), "c1")]), DONE()]).await;
        let result = results(&entries).remove(0);
        assert_eq!(result.details, Some(json!({ "step": 2 })));
        assert_eq!(
            result_text(&result),
            "line 1\nline 2\n|<harness>\n[info] from api\n[warn] from result\n[warn] Output truncated to its beginning: 1 lines, 7 bytes dropped\n</harness>"
        );
        let entry = entries
            .iter()
            .find(|candidate| TOOL_RESULT_ENTRY.is(Some(candidate)))
            .unwrap();
        assert_eq!(entry_codes(entry), json!([null, null, "truncated"]));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn offers_the_tail_window_with_the_configured_pace_not_a_head_window_and_accepts_skipped_output()
     {
        let setup = setup();
        setup.settings.lock().progress = Some(PartialProgressPolicy {
            output_interval_ms: Some(250.0),
            ..Default::default()
        });
        let windows: Arc<Mutex<Vec<Option<ShellOutputWindow>>>> = Arc::default();
        {
            let windows = windows.clone();
            add_tool(
                &setup.registry,
                tool(
                    "tailed",
                    execute(move |_, api, _| {
                        windows.lock().push(api.output_window());
                        async move {
                            api.output(OutputChunk::Text("dropped\n"), None)?;
                            api.output(
                                OutputChunk::Text("x\ny\n"),
                                Some(ShellOutputSkip {
                                    bytes: 8,
                                    newlines: 1,
                                    ends_with_newline: true,
                                }),
                            )?;
                            ret(json!({}))
                        }
                    }),
                    limits(ToolOutputLimits {
                        max_lines: Some(1.0),
                        retain: Some(OutputRetain::Tail),
                        ..Default::default()
                    }),
                ),
                None,
            );
        }
        {
            let windows = windows.clone();
            add_tool(
                &setup.registry,
                tool(
                    "headed",
                    execute(move |_, api, _| {
                        windows.lock().push(api.output_window());
                        async { ret(json!({})) }
                    }),
                    limits(ToolOutputLimits {
                        max_lines: Some(1.0),
                        ..Default::default()
                    }),
                ),
                None,
            );
        }
        let Ran {
            harness, entries, ..
        } = run_simple(
            &setup,
            vec![
                calls(&[("tailed", json!({}), "c1"), ("headed", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        let windows = windows.lock().clone();
        assert!(windows.contains(&Some(ShellOutputWindow {
            max_bytes: 50.0 * 1024.0,
            max_lines: 1.0,
            min_interval_ms: 250.0,
            bytes_per_second: 100.0 * 1024.0,
        })));
        assert!(windows.contains(&None));
        // 8 bytes written, 8 skipped, then "x\n" dropped by the window: 3 lines, 18 bytes in all.
        assert_eq!(
            result_text(&by_id(&entries)["c1"]),
            "y\n|<harness>\n[warn] Output truncated to its end: 3 lines, 18 bytes dropped\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn bounds_explicit_text_content_and_keeps_other_content() {
        let setup = setup();
        let image = json!({ "type": "image", "data": "AAAA", "mimeType": "image/png" });
        add_tool(
            &setup.registry,
            tool(
                "big",
                returning(json!({
                    "output": [{ "type": "text", "text": "a\nb\n" }, image, { "type": "text", "text": "c\nd\n" }],
                })),
                limits(ToolOutputLimits {
                    max_lines: Some(2.0),
                    retain: Some(OutputRetain::Tail),
                    ..Default::default()
                }),
            ),
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("big", json!({}), "c1")]), DONE()]).await;
        assert_eq!(
            result_text(&results(&entries)[0]),
            "[image]|c\nd\n|<harness>\n[warn] Output truncated to its end: 2 lines, 4 bytes dropped\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn turns_a_throw_into_a_tool_error_result_with_the_partial_output() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "fail",
                execute(|_, api, _| async move {
                    api.output(OutputChunk::Text("partial\n"), None)?;
                    Err(plain_error("boom"))
                }),
                no_extra,
            ),
            None,
        );
        let Ran {
            harness,
            entries,
            status,
            ..
        } = run_simple(&setup, vec![calls(&[("fail", json!({}), "c1")]), DONE()]).await;
        assert_eq!(status, "done");
        let result = results(&entries).remove(0);
        assert!(result.is_error);
        assert_eq!(
            result_text(&result),
            "partial\n|<harness>\n[error] boom\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }

    // #10549
    #[tokio::test]
    async fn records_each_result_s_span_from_the_call_s_first_run_hooks_included_also_for_calls_that_did_not_execute()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "slow",
                execute(|_, _, _| async {
                    sleep_ms(30).await;
                    Ok(empty_result())
                }),
                no_extra,
            ),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "thrower",
                execute(|_, _, _| async {
                    sleep_ms(30).await;
                    Err(plain_error("boom"))
                }),
                no_extra,
            ),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: before_tool(|call, _, _| async move {
                    sleep_ms(100).await;
                    Ok(if call.call.id == "blocked" {
                        block("no")
                    } else {
                        None
                    })
                }),
                ..ToolHooks::default()
            },
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(
            &setup,
            vec![
                calls(&[
                    ("slow", json!({}), "slow"),
                    ("thrower", json!({}), "thrower"),
                    ("slow", json!({}), "blocked"),
                ]),
                DONE(),
            ],
        )
        .await;
        let by_id = by_id(&entries);
        for id in ["slow", "thrower"] {
            assert!(by_id[id].duration_ms.unwrap() >= 125.0, "{id}");
        }
        assert!(by_id["thrower"].is_error);
        assert!(by_id["blocked"].duration_ms.unwrap() >= 95.0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn validates_arguments_before_and_after_beforetool_and_applies_blocks_and_replacements() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let seen = seen.clone();
            add_tool(
                &setup.registry,
                tool(
                    "echo",
                    execute(move |args, _, _| {
                        seen.lock().push(args);
                        async { Ok(empty_result()) }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: before_tool(|call, _, _| {
                    let decision = match call.call.id.as_str() {
                        "block" => Ok(block("not today")),
                        "throw" => Err(plain_error("hook failed")),
                        "bad" => Ok(Some(BeforeToolDecision {
                            arguments: Some(
                                json!({ "text": { "not": "a string" } })
                                    .as_object()
                                    .unwrap()
                                    .clone(),
                            ),
                            ..Default::default()
                        })),
                        _ => {
                            let text = js_template(call.call.arguments.to_value().get("text"));
                            Ok(Some(BeforeToolDecision {
                                arguments: Some(
                                    json!({ "text": format!("{text}!") })
                                        .as_object()
                                        .unwrap()
                                        .clone(),
                                ),
                                ..Default::default()
                            }))
                        }
                    };
                    async move { decision }
                }),
                ..ToolHooks::default()
            },
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(
            &setup,
            vec![
                calls(&[
                    ("echo", json!({ "text": 1 }), "coerced"),
                    ("echo", json!({ "text": { "not": "a string" } }), "invalid"),
                    ("echo", json!({}), "block"),
                    ("echo", json!({}), "throw"),
                    ("echo", json!({ "text": "x" }), "bad"),
                    ("echo", json!({ "text": "x" }), "ok"),
                ]),
                DONE(),
            ],
        )
        .await;
        // Parallel tools append their results in completion order.
        let by_id: HashMap<String, (bool, String)> = results(&entries)
            .iter()
            .map(|result| {
                (
                    result.tool_call_id.clone(),
                    (result.is_error, result_text(result)),
                )
            })
            .collect();
        assert_eq!(
            by_id["block"],
            (
                true,
                "<harness>\n[error] Tool call blocked: not today\n</harness>".to_owned()
            )
        );
        assert_eq!(
            by_id["throw"],
            (
                true,
                "<harness>\n[error] Tool call blocked: hook failed\n</harness>".to_owned()
            )
        );
        assert!(by_id["bad"].0);
        assert!(by_id["bad"].1.contains("Validation failed"));
        assert_eq!(by_id["ok"], (false, String::new()));
        assert!(by_id["invalid"].0);
        assert!(by_id["invalid"].1.contains("Validation failed"));
        // pi-ai coerces a number to a string before the first validation.
        assert_eq!(by_id["coerced"], (false, String::new()));
        let seen = seen.lock().clone();
        assert!(seen.contains(&json!({ "text": "1!" })));
        assert!(seen.contains(&json!({ "text": "x!" })));
        assert_eq!(seen.len(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn repairs_arguments_with_preparearguments_before_validation_and_a_throwing_repair_is_invalid()
     {
        let setup = setup();
        let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let seen = seen.clone();
            add_tool(
                &setup.registry,
                tool(
                    "echo",
                    execute(move |args, _, _| {
                        seen.lock().push(args);
                        async { Ok(empty_result()) }
                    }),
                    |registration| {
                        registration.prepare_arguments = Some(Arc::new(|args: &JsonValue| {
                            let text = args.get("text");
                            if text == Some(&json!("throw")) {
                                return Err(plain_error("cannot repair"));
                            }
                            Ok(match text {
                                Some(JsonValue::Number(number)) => {
                                    json!({ "text": format!("#{}", pi_js::stringify(&JsonValue::Number(number.clone()))) })
                                }
                                _ => args.clone(),
                            })
                        }));
                    },
                ),
                None,
            );
        }
        let Ran {
            harness, entries, ..
        } = run_simple(
            &setup,
            vec![
                calls(&[
                    ("echo", json!({ "text": 7 }), "fixed"),
                    ("echo", json!({ "text": "throw" }), "broken"),
                ]),
                DONE(),
            ],
        )
        .await;
        let by_id: HashMap<String, String> = results(&entries)
            .iter()
            .map(|result| (result.tool_call_id.clone(), result_text(result)))
            .collect();
        assert_eq!(by_id["fixed"], "");
        assert_eq!(
            by_id["broken"],
            "<harness>\n[error] cannot repair\n</harness>"
        );
        assert_eq!(seen.lock().clone(), [json!({ "text": "#7" })]);
        // The stored call keeps what the model sent.
        let Some(Message::Assistant(assistant)) =
            entries[2].model.as_ref().and_then(|model| model.first())
        else {
            panic!("an assistant message");
        };
        let call = assistant
            .content
            .iter()
            .find_map(|item| match item {
                AssistantContent::ToolCall(call) => Some(call),
                _ => None,
            })
            .expect("a tool call");
        assert_eq!(call.arguments.to_value(), json!({ "text": 7 }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_the_first_beforetool_block_win_and_skips_later_handlers() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool("echo", returning(json!({ "output": [] })), no_extra),
            None,
        );
        let asked: Arc<Mutex<Vec<String>>> = Arc::default();
        for (name, reason) in [("first", "first says no"), ("second", "second says no")] {
            let asked = asked.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: before_tool(move |_, _, _| {
                        asked.lock().push(name.to_owned());
                        async move { Ok(block(reason)) }
                    }),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("echo", json!({}), "c1")]), DONE()]).await;
        assert_eq!(asked.lock().clone(), ["first"]);
        assert_eq!(
            result_text(&results(&entries)[0]),
            "<harness>\n[error] Tool call blocked: first says no\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn chains_aftertool_replacements_and_observes_the_round_with_aftertools() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "echo",
                returning(json!({ "output": [{ "type": "text", "text": "raw" }] })),
                no_extra,
            ),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                after_tool: after_tool(|_, result, _, _| async move {
                    Ok(Some(ToolExecutionResult {
                        output: text_output("first"),
                        ..result
                    }))
                }),
                ..ToolHooks::default()
            },
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                after_tool: after_tool(|_, result, _, _| async move {
                    let replaced = result
                        .output
                        .as_deref()
                        .map_or(&[][..], Vec::as_slice)
                        .iter()
                        .map(|item| match item {
                            TextOrImageContent::Text(text) => text.text.to_string(),
                            _ => String::new(),
                        })
                        .collect::<Vec<_>>()
                        .join("|");
                    Ok(Some(ToolExecutionResult {
                        details: Some(json!({ "replaced": replaced })),
                        ..result
                    }))
                }),
                ..ToolHooks::default()
            },
            None,
        );
        let observed: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let observed = observed.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    after_tools: Some(Arc::new(move |assistant, entries, _, _| {
                        observed.lock().push(json!(assistant));
                        observed.lock().push(json!(entries));
                        async { Ok(None) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("echo", json!({}), "c1")]), DONE()]).await;
        let result = results(&entries).remove(0);
        assert_eq!(result_text(&result), "first");
        assert_eq!(result.details, Some(json!({ "replaced": "first" })));
        let result_entry = entries
            .iter()
            .find(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .unwrap();
        assert_eq!(
            observed.lock().clone(),
            [json!(entries[2].id), json!([result_entry.id])]
        );
        harness.close(&context()).await.unwrap();
    }

    /// Not an upstream case: upstream adds the retained output's truncation diagnostic only while `afterTool` returned
    /// the same output array (`final.output === output`), so a hook that builds an equal array drops it, and one that
    /// spreads the result keeps it.
    #[tokio::test]
    async fn an_aftertool_hook_that_rebuilds_an_equal_output_drops_the_retained_output_s_truncation()
     {
        let setup = setup();
        for name in ["kept", "rebuilt"] {
            add_tool(
                &setup.registry,
                tool(
                    name,
                    execute(|_, api, _| async move {
                        api.output(OutputChunk::Text("a\nb\nc\n"), None)?;
                        ret(json!({}))
                    }),
                    limits(ToolOutputLimits {
                        max_lines: Some(1.0),
                        retain: Some(OutputRetain::Tail),
                        ..Default::default()
                    }),
                ),
                None,
            );
        }
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                after_tool: after_tool(|call, result, _, _| async move {
                    let output = if call.call.name == "rebuilt" {
                        result.output.as_deref().cloned().map(Arc::new)
                    } else {
                        result.output.clone()
                    };
                    Ok(Some(ToolExecutionResult { output, ..result }))
                }),
                ..ToolHooks::default()
            },
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(
            &setup,
            vec![
                calls(&[("kept", json!({}), "c1"), ("rebuilt", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        let results = by_id(&entries);
        assert_eq!(
            result_text(&results["c1"]),
            "c\n|<harness>\n[warn] Output truncated to its end: 2 lines, 4 bytes dropped\n</harness>"
        );
        assert_eq!(result_text(&results["c2"]), "c\n");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_the_hooks_of_the_selected_extensions_a_task_owned_child_copies_its_owner_s_selection()
     {
        let setup = setup();
        let called_in: Arc<Mutex<Vec<pi_durable::types::ConversationId>>> = Arc::default();
        let mut echo = Extension::new("echo");
        echo.tools = Some(vec![tool(
            "echo",
            returning(json!({ "output": [] })),
            no_extra,
        )]);
        let echo = Arc::new(define_extension(echo));
        let mut audit = Extension::new("audit");
        {
            let called_in = called_in.clone();
            audit.hooks = Some(vec![hook(
                &TOOL_TASK,
                ToolHooks {
                    before_tool: before_tool(move |_, api, _| {
                        called_in.lock().push(api.conversation_id());
                        async { Ok(None) }
                    }),
                    ..ToolHooks::default()
                },
            )]);
        }
        let audit = Arc::new(define_extension(audit));
        setup.registry.install(echo.clone()).unwrap();
        setup.registry.install(audit.clone()).unwrap();
        // Audit is installed but not in the default selection.
        setup.settings.lock().extensions = Some(vec![echo]);
        let first = run_simple(&setup, vec![DONE()]).await;
        first
            .root
            .configure(
                AgentChange {
                    extensions: Some(Some(ExtensionsChange::Edit {
                        add: Some(vec![audit]),
                        remove: None,
                    })),
                    ..AgentChange::default()
                },
                &context(),
            )
            .await
            .unwrap();
        // An owner task no registered definition takes stays live and pending.
        let owner = json_task(
            "test.owner",
            "never",
            vec![("never", no_phase())],
            no_phase(),
        );
        let root_id = first.root.id();
        let child_id = harness_impl(first.harness.as_ref())
            .expect("a Harness")
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move {
                        let task_id = tx
                            .create_task(
                                &owner,
                                json!({}),
                                TaskOptions {
                                    conversation_id: Some(root_id),
                                    ..TaskOptions::new(TaskOwnership::Conversation)
                                },
                            )
                            .await?;
                        Ok(tx
                            .create_conversation(ConversationOwnership::Task { task_id })
                            .await?
                            .id)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let child = first
            .harness
            .conversation(child_id, &context())
            .await
            .unwrap()
            .expect("the child");
        let other = first
            .harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: Some(AgentChange {
                        model: Some(Some(ModelRef {
                            provider: "faux".to_owned(),
                            model_id: "faux-1".to_owned(),
                        })),
                        ..AgentChange::default()
                    }),
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        for conversation in [first.root.clone(), child.clone(), other] {
            setup
                .faux
                .set_responses(vec![calls(&[("echo", json!({}), "c1")]), DONE()]);
            submit_and_wait(conversation.as_ref(), "go").await;
        }
        assert_eq!(called_in.lock().clone(), [first.root.id(), child.id()]);
        first.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn applies_addtools_and_terminates_only_when_every_result_of_the_round_asks_to() {
        let setup = setup();
        let stop = tool(
            "stop",
            returning(json!({ "output": [], "control": { "terminate": true } })),
            no_extra,
        );
        let grow = tool(
            "grow",
            returning(json!({ "output": [], "control": { "addTools": ["extra", "stop"] } })),
            no_extra,
        );
        add_tool(&setup.registry, stop.clone(), None);
        add_tool(&setup.registry, grow.clone(), None);
        add_tool(
            &setup.registry,
            tool("extra", returning(json!({ "output": [] })), no_extra),
            None,
        );
        let first = run(
            &setup,
            vec![calls(&[("stop", json!({}), "c1")])],
            prepare(move |_harness, root| async move {
                root.configure(
                    tools(Some(ToolsChange::Exactly(vec![stop, grow]))),
                    &context(),
                )
                .await
                .unwrap();
            }),
            OpenChatOptions::default(),
        )
        .await;
        assert_eq!(first.status, "done");
        assert_eq!(first.entries.last().unwrap().kind, "pi.tool-result");
        let settled = scan_tasks(first.harness.as_ref(), first.root.id()).await;
        assert!(
            settled
                .iter()
                .all(|task| serde_json::to_value(&task.state).unwrap()["status"] == "terminal")
        );

        setup.faux.set_responses(vec![
            calls(&[("stop", json!({}), "c1"), ("grow", json!({}), "c2")]),
            DONE(),
        ]);
        let second = submit_and_wait(first.root.as_ref(), "again").await;
        assert_eq!(second["status"], "done");
        assert_eq!(
            all_entries(first.root.as_ref(), None)
                .await
                .unwrap()
                .last()
                .unwrap()
                .kind,
            "pi.assistant"
        );
        // addTools appends to the stored tool array, skipping names it already holds.
        assert_eq!(
            agent_doc(first.harness.as_ref(), first.root.id())
                .await
                .unwrap()["tools"],
            json!(["stop", "grow", "extra"])
        );
        first.harness.close(&context()).await.unwrap();
    }

    // #10858
    #[tokio::test]
    async fn does_not_terminate_on_terminate_false() {
        let setup = setup();
        let keep = tool(
            "keep",
            returning(json!({ "output": [], "control": { "terminate": false } })),
            no_extra,
        );
        add_tool(&setup.registry, keep.clone(), None);
        let Ran {
            harness,
            entries,
            status,
            ..
        } = run(
            &setup,
            vec![calls(&[("keep", json!({}), "c1")]), DONE()],
            prepare(move |_harness, root| async move {
                root.configure(tools(Some(ToolsChange::Exactly(vec![keep]))), &context())
                    .await
                    .unwrap();
            }),
            OpenChatOptions::default(),
        )
        .await;
        assert_eq!(status, "done");
        assert_eq!(entries.last().unwrap().kind, "pi.assistant");
        harness.close(&context()).await.unwrap();
    }
}

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = pi_durable::types::PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, phase_context| f(task, runtime, phase_context).boxed())
}

fn no_phase() -> Handler {
    handler(|_task, _runtime, _ctx| async { Ok(()) })
}

/// A version 1 task over JSON whose initial checkpoint is `{ phase: initial }`.
fn json_task(name: &str, initial: &str, phases: Vec<(&str, Handler)>, abort: Handler) -> JsonTask {
    let initial = initial.to_owned();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(json!({ "phase": initial }))),
        phases: phases
            .into_iter()
            .map(|(name, handler)| (name.to_owned(), handler))
            .collect(),
        abort,
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn role_of(message: &Message) -> &'static str {
    match message {
        Message::System(_) => "system",
        Message::User(_) => "user",
        Message::Assistant(_) => "assistant",
        Message::ToolResult(_) => "toolResult",
    }
}

fn assistant_text(message: &AssistantMessage) -> String {
    text_of(Some(&Message::Assistant(message.clone()))).unwrap_or_default()
}

fn after_response<F>(f: F) -> Option<pi_durable::harness::types::AfterResponseHook>
where
    F: Fn(AssistantMessage) -> Result<(), AbortReason> + Send + Sync + 'static,
{
    Some(Arc::new(move |message, _api, _context| {
        let result = f(message);
        async move { result }.boxed()
    }))
}

fn on_yield<F>(f: F) -> Option<pi_durable::harness::types::OnYieldHook>
where
    F: Fn() -> Option<YieldHookResult> + Send + Sync + 'static,
{
    Some(Arc::new(move |_message, _api, _context| {
        let result = f();
        async move { Ok(result) }.boxed()
    }))
}

fn continue_with(text: &str) -> YieldHookResult {
    YieldHookResult::Continue {
        continue_: UserInput::Text(text.to_owned()),
    }
}

/// Call `onPayload` as pi-ai does, and return the body it sends.
async fn send_payload(
    options: Option<&pi_ai::types::SimpleStreamOptions>,
    model: &pi_ai::types::Model,
    body: JsonValue,
) -> JsonValue {
    let on_payload = options
        .and_then(|options| options.base.base.on_payload.clone())
        .expect("an onPayload callback");
    on_payload(body.clone(), model)
        .await
        .expect("the payload callback")
        .unwrap_or(body)
}

mod generation_hooks {
    use super::*;

    #[tokio::test]
    async fn replaces_request_messages_observes_responses_and_continues_on_yield() {
        let setup = setup();
        let requests: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        let record = || {
            let requests = requests.clone();
            FauxResponseStep::factory(move |request, _, _, _| {
                let mut requests = requests.lock();
                requests.push(
                    request
                        .messages
                        .iter()
                        .map(|message| {
                            format!(
                                "{}:{}",
                                role_of(message),
                                text_of(Some(message)).unwrap_or_default()
                            )
                        })
                        .collect(),
                );
                Ok(faux_assistant_message(
                    faux_text(format!("answer {}", requests.len())),
                    FauxAssistantMessageOptions::default(),
                ))
            })
        };
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                before_request: Some(Arc::new(|request: BeforeRequest, _, _| {
                    let mut messages = request.messages;
                    messages.push(
                        serde_json::from_value(
                            json!({ "role": "user", "content": "injected", "timestamp": 0 }),
                        )
                        .unwrap(),
                    );
                    async move { Ok(Some(BeforeRequest { messages })) }.boxed()
                })),
                ..GenerationHooks::default()
            },
            None,
        );
        let responses: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let responses = responses.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    after_response: after_response(move |message| {
                        responses.lock().push(assistant_text(&message));
                        Ok(())
                    }),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        let yields = Arc::new(AtomicUsize::new(0));
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: on_yield(move || {
                    (yields.fetch_add(1, Ordering::SeqCst) == 0).then(|| {
                        YieldHookResult::Continue {
                            continue_: serde_json::from_value(
                                json!([{ "type": "text", "text": "keep going" }]),
                            )
                            .unwrap(),
                        }
                    })
                }),
                ..GenerationHooks::default()
            },
            None,
        );
        let Ran {
            harness,
            entries,
            status,
            ..
        } = run_simple(&setup, vec![record(), record()]).await;
        assert_eq!(status, "done");
        let first = requests.lock()[0].clone();
        assert_eq!(first[first.len() - 2..], ["user:go", "user:injected"]);
        assert_eq!(responses.lock().clone(), ["answer 1", "answer 2"]);
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.assistant", "pi.user", "pi.assistant"]
        );
        // The injected message was used for the request only.
        assert!(!entries.iter().any(|entry| {
            text_of(entry.model.as_ref().and_then(|model| model.first())).as_deref()
                == Some("injected")
        }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn chains_beforeproviderrequest_over_every_provider_request_body() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    before_provider_request: Some(Arc::new(move |request, _, _| {
                        seen.lock().push(json!({
                            "hook": "first",
                            "model": format!("{}/{}", request.model.provider, request.model.id),
                            "payload": request.payload,
                        }));
                        let mut payload = request.payload;
                        payload["first"] = json!(true);
                        async move { Ok(Some(ProviderPayload { payload })) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    before_provider_request: Some(Arc::new(move |request, _, _| {
                        seen.lock().push(json!({
                            "hook": "keep",
                            "model": format!("{}/{}", request.model.provider, request.model.id),
                            "payload": request.payload,
                        }));
                        async { Ok(None) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                before_provider_request: Some(Arc::new(|request, _, _| {
                    let mut payload = request.payload;
                    payload["last"] = json!(true);
                    async move { Ok(Some(ProviderPayload { payload })) }.boxed()
                })),
                ..GenerationHooks::default()
            },
            None,
        );
        let sent: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        // pi-ai builds a body per provider call, and again when it resends within one attempt.
        let respond = {
            let sent = sent.clone();
            FauxResponseStep::async_factory(move |_context, options, _state, model| {
                let options = options.cloned();
                let model = model.clone();
                let sent = sent.clone();
                async move {
                    let first = send_payload(options.as_ref(), &model, json!({ "body": 1 })).await;
                    sent.lock().push(first);
                    let second = send_payload(options.as_ref(), &model, json!({ "body": 2 })).await;
                    sent.lock().push(second);
                    Ok(done_message())
                }
            })
        };
        let Ran {
            harness, status, ..
        } = run_simple(&setup, vec![respond]).await;
        assert_eq!(status, "done");
        assert_eq!(
            sent.lock().clone(),
            [
                json!({ "body": 1, "first": true, "last": true }),
                json!({ "body": 2, "first": true, "last": true }),
            ]
        );
        assert_eq!(
            seen.lock().clone(),
            [
                json!({ "hook": "first", "model": "faux/faux-1", "payload": { "body": 1 } }),
                json!({ "hook": "keep", "model": "faux/faux-1", "payload": { "body": 1, "first": true } }),
                json!({ "hook": "first", "model": "faux/faux-1", "payload": { "body": 2 } }),
                json!({ "hook": "keep", "model": "faux/faux-1", "payload": { "body": 2, "first": true } }),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_a_throwing_beforeproviderrequest_hook_and_continues_the_chain() {
        let setup = setup();
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                before_provider_request: Some(Arc::new(|_, _, _| {
                    async { Err(plain_error("broken hook")) }.boxed()
                })),
                ..GenerationHooks::default()
            },
            Some("broken"),
        );
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                before_provider_request: Some(Arc::new(|request, _, _| {
                    let mut payload = request.payload;
                    payload["after"] = json!(true);
                    async move { Ok(Some(ProviderPayload { payload })) }.boxed()
                })),
                ..GenerationHooks::default()
            },
            None,
        );
        let sent: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        let respond = {
            let sent = sent.clone();
            FauxResponseStep::async_factory(move |_context, options, _state, model| {
                let options = options.cloned();
                let model = model.clone();
                let sent = sent.clone();
                async move {
                    *sent.lock() =
                        Some(send_payload(options.as_ref(), &model, json!({ "body": 1 })).await);
                    Ok(done_message())
                }
            })
        };
        let Ran {
            harness, status, ..
        } = run_simple(&setup, vec![respond]).await;
        assert_eq!(status, "done");
        assert_eq!(
            sent.lock().clone(),
            Some(json!({ "body": 1, "after": true }))
        );
        let infos: Vec<_> = setup
            .infos
            .lock()
            .iter()
            .filter(|info| info.kind() == "extension_error")
            .cloned()
            .collect();
        assert_eq!(infos.len(), 1);
        assert_match_object(
            &serde_json::to_value(&infos[0]).unwrap(),
            &json!({ "extension": "broken" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_run_s_input_open_across_an_onyield_continuation_and_answers_it_with_the_final_answer()
     {
        let setup = setup();
        let yields = Arc::new(AtomicUsize::new(0));
        let harness_cell: Arc<OnceLock<Arc<dyn Harness>>> = Arc::default();
        let input_cell: Arc<Mutex<Option<pi_durable::types::SubmissionId>>> = Arc::default();
        let status_at_second_request: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: on_yield(move || {
                    (yields.fetch_add(1, Ordering::SeqCst) == 0).then(|| continue_with("again"))
                }),
                ..GenerationHooks::default()
            },
            None,
        );
        let second = {
            let harness_cell = harness_cell.clone();
            let input_cell = input_cell.clone();
            let status_at_second_request = status_at_second_request.clone();
            FauxResponseStep::async_factory(move |_, _, _, _| {
                let harness = harness_cell.get().expect("the Harness").clone();
                let input_cell = input_cell.clone();
                let status_at_second_request = status_at_second_request.clone();
                async move {
                    let live = live(harness.as_ref(), ROOT_CONVERSATION_ID).await.unwrap();
                    let input: pi_durable::types::SubmissionId =
                        serde_json::from_value(live["run"]["inputs"][0].clone()).unwrap();
                    *input_cell.lock() = Some(input);
                    let submission = harness
                        .submission(input, &context())
                        .await
                        .unwrap()
                        .expect("the input");
                    let status = submission.status(&context()).await.unwrap();
                    *status_at_second_request.lock() =
                        Some(serde_json::to_value(status).unwrap()["status"].clone());
                    Ok(faux_assistant_message(
                        faux_text("second"),
                        FauxAssistantMessageOptions::default(),
                    ))
                }
            })
        };
        let result = run(
            &setup,
            vec![answer("first"), second],
            prepare({
                let harness_cell = harness_cell.clone();
                move |opened, _root| {
                    let _ = harness_cell.set(opened);
                    async {}
                }
            }),
            OpenChatOptions::default(),
        )
        .await;
        assert_eq!(
            status_at_second_request.lock().clone(),
            Some(json!("placed"))
        );
        let answers: Vec<&EntryRecord> = result
            .entries
            .iter()
            .filter(|entry| entry.kind == "pi.assistant")
            .collect();
        let input = input_cell.lock().expect("the input");
        let harness = result.harness.clone();
        let status = harness
            .submission(input, &context())
            .await
            .unwrap()
            .expect("the input")
            .status(&context())
            .await
            .unwrap();
        assert_match_object(
            &serde_json::to_value(status).unwrap(),
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn observes_responses_that_arrive_by_polling_a_deferred_request() {
        let setup = chat_setup(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                pending_fetches: Some(1.0),
                poll_after_ms: Some(1.0),
            }),
            ..Default::default()
        });
        let observed: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let observed = observed.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    after_response: after_response(move |message| {
                        observed.lock().push(format!(
                            "{}:{}",
                            serde_json::to_value(message.stop_reason)
                                .unwrap()
                                .as_str()
                                .unwrap(),
                            assistant_text(&message)
                        ));
                        Ok(())
                    }),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        setup.settings.lock().stream =
            Some(serde_json::from_value(json!({ "deferred": true })).unwrap());
        let result = run_simple(&setup, vec![answer("late")]).await;
        assert_eq!(result.status, "done");
        // The still-deferred results are not terminal.
        assert_eq!(observed.lock().clone(), ["stop:late"]);
        result.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_the_first_onyield_continuation_win_and_reports_throws_without_stopping_later_handlers()
     {
        let setup = setup();
        let called: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let called = called.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    after_response: after_response(move |_| {
                        called.lock().push("throwing observer".to_owned());
                        Err(plain_error("observer failed"))
                    }),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        {
            let called = called.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    after_response: after_response(move |_| {
                        called.lock().push("next observer".to_owned());
                        Ok(())
                    }),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        let yields = Arc::new(AtomicUsize::new(0));
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: on_yield(move || {
                    (yields.fetch_add(1, Ordering::SeqCst) == 0).then(|| continue_with("first"))
                }),
                ..GenerationHooks::default()
            },
            None,
        );
        {
            let called = called.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    on_yield: on_yield(move || {
                        let mut called = called.lock();
                        called.push("second onYield".to_owned());
                        (called
                            .iter()
                            .filter(|name| *name == "second onYield")
                            .count()
                            == 1)
                            .then(|| continue_with("second"))
                    }),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![answer("a"), answer("b"), answer("c")]).await;
        // The first continuation skips the second handler; on the next answer the second handler's continuation wins.
        let users: Vec<Option<String>> = entries
            .iter()
            .filter(|entry| entry.kind == "pi.user")
            .map(|entry| text_of(entry.model.as_ref().and_then(|model| model.first())))
            .collect();
        assert_eq!(
            users,
            [
                Some("go".to_owned()),
                Some("first".to_owned()),
                Some("second".to_owned())
            ]
        );
        let called = called.lock().clone();
        assert_eq!(
            called
                .iter()
                .filter(|name| *name == "second onYield")
                .count(),
            2
        );
        assert_eq!(
            called
                .iter()
                .filter(|name| *name == "next observer")
                .count(),
            3
        );
        assert!(messages_of(&setup.reports.lock()).contains(&"observer failed".to_owned()));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_durable_hook_decisions_in_task_memos() {
        let setup = setup();
        let asked = Arc::new(AtomicUsize::new(0));
        add_tool(
            &setup.registry,
            tool("echo", returning(json!({ "output": [] })), no_extra),
            None,
        );
        {
            let asked = asked.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: before_tool(move |_, api, hook_context| {
                        asked.fetch_add(1, Ordering::SeqCst);
                        async move {
                            let decision = api
                                .memo_or("approval:decision", json!("approved"), &hook_context)
                                .await?;
                            assert_eq!(
                                api.memo_or("approval:decision", json!("denied"), &hook_context)
                                    .await?,
                                decision
                            );
                            Ok(None)
                        }
                    }),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        let Ran { harness, .. } =
            run_simple(&setup, vec![calls(&[("echo", json!({}), "c1")]), DONE()]).await;
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        harness.close(&context()).await.unwrap();
    }
}

/// `value` with its numbers as JavaScript writes them, so `42.0` equals `42`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(value)).unwrap()
}

/// Start `future` at once, as calling an async JavaScript function runs it to its first `await`, and let it run on.
/// The handle yields its output.
fn start<T: Send + 'static>(
    future: impl Future<Output = T> + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let mut future = future.boxed();
    let waker = futures::task::noop_waker();
    let mut poll_context = std::task::Context::from_waker(&waker);
    match future.as_mut().poll(&mut poll_context) {
        std::task::Poll::Ready(output) => tokio::spawn(async move { output }),
        std::task::Poll::Pending => tokio::spawn(future),
    }
}

fn node_env(cwd: &str) -> Arc<dyn ExecutionEnv> {
    Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
        cwd: cwd.to_owned(),
        shell_path: None,
        shell_env: None,
        watch: None,
    }))
}

fn env_builder<F>(f: F) -> ChatEnv
where
    F: Fn(
            pi_durable::harness::types::EnvTarget,
        ) -> Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>
        + Send
        + Sync
        + 'static,
{
    let builder: EnvBuilder = Arc::new(move |target, _context| {
        let env = f(target);
        async move { env }.boxed()
    });
    ChatEnv::Builder(builder)
}

mod tool_execution_api {
    use super::*;

    #[tokio::test]
    async fn builds_the_environment_per_call_from_the_conversation_s_cwd_and_runs_commits_memos_and_child_tasks()
     {
        let setup = setup();
        let child = json_task(
            "test.child",
            "run",
            vec![(
                "run",
                handler(|task, runtime, call_context| async move {
                    let n = task.input["n"].as_f64().expect("n");
                    runtime
                        .commit(
                            Box::new(move |_tx, _current| {
                                async move { Ok(Some(crate::task_support::completed(json!(n * 2.0)))) }
                                    .boxed()
                            }),
                            &call_context,
                            None,
                        )
                        .await
                }),
            )],
            no_phase(),
        );
        add_task(
            &setup.registry,
            pi_durable::harness::types::AnyTask::new(child.clone()),
            None,
        );
        let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let probe = {
            let seen = seen.clone();
            tool(
                "probe",
                execute(move |_, api, _| {
                    let seen = seen.clone();
                    let child = child.clone();
                    async move {
                        let push = |value: JsonValue| seen.lock().push(value);
                        push(json!(api.env().map(|env| env.cwd().to_owned())));
                        push(json!(
                            api.agent(&context())
                                .await?
                                .tools
                                .iter()
                                .map(|each| each.name.clone())
                                .collect::<Vec<_>>()
                        ));
                        push(json!(api.registry().extension("tool:probe").is_some()));
                        let conversation_id = api.conversation_id();
                        let call_id = api.call_id().to_owned();
                        let entry = api
                            .commit(
                                Box::new(move |tx: &dyn Tx| {
                                    async move {
                                        // The next call runs in the new directory: its environment is built when it
                                        // executes.
                                        configure(
                                            tx,
                                            conversation_id,
                                            &AgentChange {
                                                cwd: Some(Some("/".to_owned())),
                                                ..AgentChange::default()
                                            },
                                        )
                                        .await?;
                                        let mut draft = EntryDraft::new("test.note");
                                        draft.data = Some(json!(call_id));
                                        Ok(Box::new(tx.append_entry(conversation_id, draft).await?)
                                            as CommitValue)
                                    }
                                    .boxed()
                                }),
                                &context(),
                                None,
                            )
                            .await?;
                        let entry = downcast_commit::<EntryRecord>(entry).expect("an entry");
                        push(json!(entry.by_task_id == Some(api.task_id())));
                        push(api.memo_or("m", json!(1), &context()).await?);
                        push(api.memo_or("m", json!(2), &context()).await?);
                        let id = api
                            .create_task(
                                &child,
                                json!({ "n": 21 }),
                                ToolTaskOptions {
                                    task: TaskOptions::new(TaskOwnership::Conversation),
                                    key: None,
                                },
                                &context(),
                            )
                            .await?;
                        let done = api.wait_for_task(id, &context()).await?;
                        push(js(
                            &serde_json::to_value(&done).unwrap()["state"]["outcome"],
                        ));
                        Ok(empty_result())
                    }
                }),
                no_extra,
            )
        };
        add_tool(&setup.registry, probe, None);
        setup.faux.set_responses(vec![
            calls(&[("probe", json!({}), "c1"), ("probe", json!({}), "c2")]),
            DONE(),
        ]);
        setup.settings.lock().tool_execution = Some(ToolExecutionMode::Sequential);
        let targets: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let opened = {
            let targets = targets.clone();
            open_chat(
                Arc::new(MemoryStorage::new()),
                &setup,
                OpenChatOptions {
                    env: Some(env_builder(move |target| {
                        targets
                            .lock()
                            .push(json!([target.conversation_id, target.cwd]));
                        Ok(Some(node_env(target.cwd.as_deref().unwrap_or("/tmp"))))
                    })),
                },
            )
            .await
            .unwrap()
        };
        let (harness, root) = (opened.harness, opened.root);
        root.configure(
            AgentChange {
                cwd: Some(Some("/tmp".to_owned())),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
        submit_and_wait(root.as_ref(), "go").await;
        let outcome = json!({ "status": "completed", "result": 42 });
        let call = |cwd: &str| {
            vec![
                json!(cwd),
                json!(["probe"]),
                json!(true),
                json!(true),
                json!(1),
                json!(1),
                outcome.clone(),
            ]
        };
        assert_eq!(seen.lock().clone(), [call("/tmp"), call("/")].concat());
        let targets = targets.lock().clone();
        assert!(targets.contains(&json!([root.id(), "/tmp"])));
        assert!(targets.contains(&json!([root.id(), "/"])));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_a_throwing_environment_with_a_tool_error_result_and_reports_it_once_while_preparing()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "probe",
                returning(json!({ "output": [{ "type": "text", "text": "ran" }] })),
                no_extra,
            ),
            None,
        );
        let Ran {
            harness, entries, ..
        } = run(
            &setup,
            vec![calls(&[("probe", json!({}), "c1")]), DONE()],
            None,
            OpenChatOptions {
                env: Some(env_builder(|_| Err(plain_error("no sandbox")))),
            },
        )
        .await;
        let result = results(&entries).remove(0);
        assert!(result.is_error);
        assert_eq!(
            result_text(&result),
            "<harness>\n[error] no sandbox\n</harness>"
        );
        // Each preparation reports the failure and renders without an environment.
        assert_eq!(
            messages_of(&setup.reports.lock())
                .iter()
                .filter(|message| *message == "no sandbox")
                .count(),
            2
        );
        harness.close(&context()).await.unwrap();
    }
}

mod coding_tools {
    use super::*;

    fn directory() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("pi-durable-coding-")
            .tempdir()
            .unwrap()
    }

    #[tokio::test]
    async fn answers_a_failing_command_with_its_retained_tail_and_diagnostics_in_order() {
        let directory = directory();
        let setup = setup();
        add_tool(&setup.registry, create_bash_tool(None), None);
        let command = "i=1; while [ $i -le 3000 ]; do echo line-$i; i=$((i + 1)); done; exit 7";
        setup.faux.set_responses(vec![
            calls(&[("bash", json!({ "command": command }), "b")]),
            DONE(),
        ]);
        let env = node_env(directory.path().to_str().unwrap());
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions {
                env: Some(ChatEnv::Env(env)),
            },
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        let entry = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .find(|candidate| TOOL_RESULT_ENTRY.is(Some(candidate)))
            .expect("a result");
        let result = results(std::slice::from_ref(&entry)).remove(0);
        assert!(result.is_error);
        let text = result_text(&result);
        assert!(text.starts_with("line-1001\n"), "{text}");
        assert_eq!(
            entry_codes(&entry),
            json!(["full_output", "exit_code", "truncated"])
        );
        assert!(text.contains("line-3000\n|<harness>\n[info] Full output: "));
        assert!(text.contains(
            "\n[error] Command exited with code 7\n[warn] Output truncated to its end: 1000 lines, "
        ));
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_edits_and_runs_a_command_in_one_run_then_answers() {
        let directory = directory();
        std::fs::write(directory.path().join("notes.txt"), "hello world\n").unwrap();
        let setup = setup();
        let mut coding = Extension::new("coding");
        coding.tools = Some(vec![
            create_read_tool(Default::default()),
            create_edit_tool(),
            create_bash_tool(None),
        ]);
        setup
            .registry
            .install(Arc::new(define_extension(coding)))
            .unwrap();
        setup.faux.set_responses(vec![
            calls(&[("read", json!({ "path": "notes.txt" }), "r")]),
            calls(&[(
                "edit",
                json!({ "path": "notes.txt", "edits": [{ "oldText": "world", "newText": "durable" }] }),
                "e",
            )]),
            calls(&[("bash", json!({ "command": "cat notes.txt" }), "b")]),
            DONE(),
        ]);
        let env = node_env(directory.path().to_str().unwrap());
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions {
                env: Some(ChatEnv::Env(env)),
            },
        )
        .await
        .unwrap();
        let settled = submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(settled["status"], "done");
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(
            results(&entries)
                .iter()
                .map(|result| (
                    result.tool_name.clone(),
                    result.is_error,
                    result_text(result)
                ))
                .collect::<Vec<_>>(),
            [
                ("read".to_owned(), false, "hello world\n".to_owned()),
                (
                    "edit".to_owned(),
                    false,
                    "Successfully replaced 1 block(s) in notes.txt.".to_owned()
                ),
                ("bash".to_owned(), false, "hello durable\n".to_owned()),
            ]
        );
        assert_eq!(entries.last().unwrap().kind, "pi.assistant");
        assert_eq!(
            std::fs::read_to_string(directory.path().join("notes.txt")).unwrap(),
            "hello durable\n"
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

mod tool_progress_and_lifetime {
    use super::*;

    #[tokio::test]
    async fn applies_the_default_output_limits() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "lines",
                execute(|_, api, _| async move {
                    for index in 1..=2500 {
                        api.output(OutputChunk::Text(&format!("{index}\n")), None)?;
                    }
                    ret(json!({}))
                }),
                no_extra,
            ),
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("lines", json!({}), "c1")]), DONE()]).await;
        let text = result_text(&results(&entries)[0]);
        assert!(text.starts_with("1\n2\n"));
        assert!(text.ends_with(
            "\n2000\n|<harness>\n[warn] Output truncated to its beginning: 500 lines, 2500 bytes dropped\n</harness>"
        ));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn sanitizes_running_output_but_keeps_explicit_result_content_as_the_tool_returned_it() {
        let setup = setup();
        let slot_output: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        {
            let slot_output = slot_output.clone();
            add_tool(
                &setup.registry,
                tool(
                    "noisy",
                    execute(move |_, api, _| {
                        let slot_output = slot_output.clone();
                        async move {
                            api.output(OutputChunk::Text("a\u{0007}b\r\n"), None)?;
                            api.details(json!({ "ready": true }), &context()).await?;
                            let live = api
                                .snapshot(
                                    &LIVE_DOC.erased(),
                                    DocArgs::owned(api.conversation_id()),
                                    &context(),
                                )
                                .await?
                                .map(|value| value.to_value());
                            *slot_output.lock() =
                                live.map(|live| live["tools"][0]["output"].clone());
                            ret(json!({}))
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "explicit",
                returning(json!({ "output": [{ "type": "text", "text": "c\u{001b}d" }] })),
                no_extra,
            ),
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(
            &setup,
            vec![
                calls(&[("noisy", json!({}), "c1"), ("explicit", json!({}), "c2")]),
                DONE(),
            ],
        )
        .await;
        assert_eq!(slot_output.lock().clone(), Some(json!("ab\n")));
        let by_id = by_id(&entries);
        assert_eq!(result_text(&by_id["c1"]), "ab\n");
        assert_eq!(result_text(&by_id["c2"]), "c\u{001b}d");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_control_keys_set_to_undefined_instead_of_faulting() {
        let setup = setup();
        // `terminate: undefined` is an absent `terminate`.
        add_tool(
            &setup.registry,
            tool(
                "grow",
                execute(|_, _, _| async {
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(Vec::new().into()),
                        control: Some(ToolControl {
                            add_tools: Some(vec!["extra".to_owned()]),
                            terminate: None,
                            handoff: None,
                        }),
                        ..Default::default()
                    }))
                }),
                no_extra,
            ),
            None,
        );
        let extra = tool("extra", returning(json!({ "output": [] })), no_extra);
        add_tool(&setup.registry, extra.clone(), None);
        let Ran {
            harness,
            root,
            status,
            ..
        } = run(
            &setup,
            vec![calls(&[("grow", json!({}), "c1")]), DONE()],
            prepare(move |_harness, conversation| async move {
                conversation
                    .configure(tools(Some(ToolsChange::Remove(vec![extra]))), &context())
                    .await
                    .unwrap();
            }),
            OpenChatOptions::default(),
        )
        .await;
        assert_eq!(status, "done");
        // addTools deletes the name from a stored `{ remove }` filter.
        assert_eq!(
            agent_doc(harness.as_ref(), root.id()).await.unwrap()["tools"],
            json!({ "remove": [] })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn uses_explicit_null_details_instead_of_the_last_reported_value() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "null",
                execute(|_, api, _| async move {
                    api.details(json!({ "old": 1 }), &context()).await?;
                    ret(json!({ "output": [], "details": null }))
                }),
                no_extra,
            ),
            None,
        );
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("null", json!({}), "c1")]), DONE()]).await;
        assert_eq!(
            serde_json::to_value(&results(&entries)[0])
                .unwrap()
                .get("details"),
            Some(&JsonValue::Null)
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_details_promises_with_coalesced_progress_commits_and_the_terminal_commit() {
        let setup = setup();
        let settled: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let settled = settled.clone();
            add_tool(
                &setup.registry,
                tool(
                    "details",
                    execute(move |_, api, _| {
                        let settled = settled.clone();
                        async move {
                            // Three updates in one throttle window coalesce; the last is still pending when execute()
                            // returns.
                            let update = |n: u32, name: &'static str| {
                                let api = api.clone();
                                let settled = settled.clone();
                                start(async move {
                                    let result = api.details(json!({ "n": n }), &context()).await;
                                    settled.lock().push(name.to_owned());
                                    result
                                })
                            };
                            let first = update(1, "first");
                            let _second = update(2, "second");
                            first.await.unwrap()?;
                            let _third = update(3, "third");
                            ret(json!({ "output": [] }))
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        let Ran {
            harness, entries, ..
        } = run_simple(&setup, vec![calls(&[("details", json!({}), "c1")]), DONE()]).await;
        assert_eq!(settled.lock().clone(), ["first", "second", "third"]);
        assert_eq!(results(&entries)[0].details, Some(json!({ "n": 3 })));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn finishes_a_call_under_the_implementation_it_resolved_when_the_tool_is_replaced_mid_call()
     {
        let setup = setup();
        let started = deferred::<()>();
        let finished = deferred::<()>();
        let v1 = {
            let started = started.clone();
            let finished = finished.clone();
            tool(
                "work",
                execute(move |_, _, _| {
                    started.resolve(());
                    let finished = finished.promise.clone();
                    async move {
                        finished.await?;
                        ret(json!({ "output": [{ "type": "text", "text": "v1" }] }))
                    }
                }),
                no_extra,
            )
        };
        add_tool(&setup.registry, v1, None);
        setup
            .faux
            .set_responses(vec![calls(&[("work", json!({}), "c1")]), DONE()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        started.promise.clone().await.unwrap();
        // The same extension name replaces the old one in place.
        add_tool(
            &setup.registry,
            tool(
                "work",
                returning(json!({ "output": [{ "type": "text", "text": "v2" }] })),
                no_extra,
            ),
            None,
        );
        finished.resolve(());
        submission.wait(&context()).await.unwrap();
        assert_eq!(
            result_text(&results(&all_entries(opened.root.as_ref(), None).await.unwrap())[0]),
            "v1"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn uses_a_section_and_hook_extension_reloaded_mid_run_from_the_run_s_next_request() {
        let setup = setup();
        let requests: Arc<Mutex<Vec<String>>> = Arc::default();
        let prompt = |version: &'static str| {
            let requests = requests.clone();
            let mut extension = Extension::new("prompt");
            extension.sections = Some(vec![section(
                "mode",
                Arc::new(move |_input, _context| {
                    async move { Ok(Some(version.to_owned())) }.boxed()
                }),
                None,
            )]);
            extension.hooks = Some(vec![hook(
                &GENERATION_TASK,
                GenerationHooks {
                    before_request: Some(Arc::new(move |_, _, _| {
                        requests.lock().push(version.to_owned());
                        async { Ok(None) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
            )]);
            Arc::new(define_extension(extension))
        };
        setup.registry.install(prompt("v1")).unwrap();
        let running = deferred::<()>();
        let reloaded = deferred::<()>();
        {
            let running = running.clone();
            let reloaded = reloaded.clone();
            add_tool(
                &setup.registry,
                tool(
                    "work",
                    execute(move |_, _, _| {
                        running.resolve(());
                        let reloaded = reloaded.promise.clone();
                        async move {
                            reloaded.await?;
                            Ok(empty_result())
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("work", json!({}), "c1")]), DONE()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        running.promise.clone().await.unwrap();
        setup.registry.install(prompt("v2")).unwrap();
        reloaded.resolve(());
        submission.wait(&context()).await.unwrap();
        let sections: Vec<JsonValue> = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .iter()
            .filter_map(|entry| match entry.model.as_ref()?.first()? {
                Message::System(system) => system
                    .sections
                    .as_ref()
                    .map(|sections| serde_json::to_value(sections).unwrap()),
                _ => None,
            })
            .collect();
        assert_eq!(
            sections,
            [
                json!({ "mode": "<mode>\nv1\n</mode>" }),
                json!({ "mode": "<mode>\nv2\n</mode>" }),
            ]
        );
        assert_eq!(requests.lock().clone(), ["v1", "v2"]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_invocation_bound_waits_and_stops_watches_when_the_tool_s_invocation_ends() {
        let setup = setup();
        let never = json_task(
            "test.never",
            "never",
            vec![("never", no_phase())],
            no_phase(),
        );
        type Wait =
            tokio::task::JoinHandle<Result<pi_durable::harness::types::SettledTask, AbortReason>>;
        let wait: Arc<Mutex<Option<Wait>>> = Arc::default();
        let watch_closed: Arc<Mutex<Option<chord::watch::Closed>>> = Arc::default();
        {
            let wait = wait.clone();
            let watch_closed = watch_closed.clone();
            add_tool(
                &setup.registry,
                tool(
                    "detach",
                    execute(move |_, api, _| {
                        let wait = wait.clone();
                        let watch_closed = watch_closed.clone();
                        let never = never.clone();
                        async move {
                            // The child's definition is not registered, so it stays pending.
                            let child = api
                                .create_task(
                                    &never,
                                    json!({}),
                                    ToolTaskOptions {
                                        task: TaskOptions::new(TaskOwnership::Conversation),
                                        key: None,
                                    },
                                    &context(),
                                )
                                .await?;
                            let waiting = {
                                let api = api.clone();
                                start(async move { api.wait_for_task(child, &context()).await })
                            };
                            *wait.lock() = Some(waiting);
                            let watch = api
                                .watch_doc(
                                    &LIVE_DOC.erased(),
                                    DocArgs::owned(api.conversation_id()),
                                    &context(),
                                )
                                .await?;
                            *watch_closed.lock() = Some(watch.expect("a watch").closed());
                            Ok(empty_result())
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        let Ran { harness, .. } =
            run_simple(&setup, vec![calls(&[("detach", json!({}), "c1")]), DONE()]).await;
        let wait = wait.lock().take().expect("the wait");
        let error = wait.await.unwrap().expect_err("the wait rejects");
        assert!(
            message(&error).contains("invocation has ended"),
            "{}",
            message(&error)
        );
        let closed = watch_closed.lock().take().expect("the watch");
        closed.await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_details_still_waiting_when_the_call_is_aborted_during_aftertool() {
        let setup = setup();
        type Pending = tokio::task::JoinHandle<Result<(), AbortReason>>;
        let pending_details: Arc<Mutex<Option<Pending>>> = Arc::default();
        let in_after_tool = deferred::<()>();
        {
            let pending_details = pending_details.clone();
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |_, api, _| {
                        let pending_details = pending_details.clone();
                        async move {
                            api.output(OutputChunk::Text("first\n"), None)?;
                            // The output commit is in flight, so these details wait for the next throttle window.
                            let pending = {
                                let api = api.clone();
                                start(
                                    async move { api.details(json!({ "step": 1 }), &context()).await },
                                )
                            };
                            *pending_details.lock() = Some(pending);
                            ret(json!({}))
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        {
            let in_after_tool = in_after_tool.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    after_tool: after_tool(move |_, result, _, call_context| {
                        let in_after_tool = in_after_tool.clone();
                        async move {
                            // The abort handler's result runs the hooks too (#11043); only the executed call's waits.
                            if result
                                .diagnostics
                                .iter()
                                .flatten()
                                .any(|diagnostic| diagnostic.code.as_deref() == Some("aborted"))
                            {
                                return Ok(None);
                            }
                            in_after_tool.resolve(());
                            aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                            Ok(None)
                        }
                    }),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("slow", json!({}), "c1")]), DONE()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        in_after_tool.promise.clone().await.unwrap();
        let task_id: TaskId = serde_json::from_value(
            live(harness.as_ref(), root.id()).await.unwrap()["tools"][0]["taskId"].clone(),
        )
        .unwrap();
        harness.abort_task(task_id, &context()).await.unwrap();
        let pending = pending_details.lock().take().expect("the details");
        assert!(pending.await.unwrap().is_err());
        submission.wait(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_an_aborted_tool_with_only_its_durable_output_discarding_buffered_output() {
        let setup = setup();
        let buffered = deferred::<()>();
        {
            let buffered = buffered.clone();
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |_, api, call_context| {
                        let buffered = buffered.clone();
                        async move {
                            api.output(OutputChunk::Text("durable\n"), None)?;
                            // The first output commits at once; this one waits for the next throttle window.
                            sleep_ms(20).await;
                            api.output(OutputChunk::Text("buffered\n"), None)?;
                            buffered.resolve(());
                            aborted(call_context.abort_signal().unwrap().clone()).await
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("slow", json!({}), "c1")]), DONE()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        buffered.promise.clone().await.unwrap();
        let task_id: TaskId = serde_json::from_value(
            live(harness.as_ref(), root.id()).await.unwrap()["tools"][0]["taskId"].clone(),
        )
        .unwrap();
        harness.abort_task(task_id, &context()).await.unwrap();
        submission.wait(&context()).await.unwrap();
        assert_eq!(
            result_text(&results(&all_entries(root.as_ref(), None).await.unwrap())[0]),
            "durable\n|<harness>\n[error] Tool slow was aborted\n</harness>"
        );
        harness.close(&context()).await.unwrap();
    }
}

/// Rust-only: tools whose `execute()` returns details or structured output nested 100,000 levels deep, which
/// upstream's copies cannot walk (`copyJson` throws a RangeError). The expected values are what upstream stores and
/// reports at the pin, read with a vitest script run against it: the structured output check sees the value first, so
/// a model-issued call reports a schema-less tool's structured output and completes, and stores none; deep details,
/// and the deep structured output a nested call keeps, fault the call in its settling commit. A blocked call never
/// runs `execute()`. Unlike upstream, the `afterTool` hooks get the result without the deep values.
mod execute_returning_values_nested_too_deep {
    use super::*;

    const DEPTH: usize = 100_000;

    /// `DEPTH` arrays inside one another, built without recursion.
    fn deep() -> JsonValue {
        let mut value = json!([]);
        for _ in 1..DEPTH {
            value = JsonValue::Array(vec![value]);
        }
        value
    }

    /// How tool `p` is called.
    #[derive(Clone, Copy, PartialEq)]
    enum Call {
        /// By the model.
        Model,
        /// By the model, and a `beforeTool` hook blocks it.
        Blocked,
        /// Through `executeTool()` by tool `caller`, which the model calls.
        Nested,
    }

    /// What `p` returns nested too deep.
    #[derive(Clone, Copy)]
    enum Field {
        Details,
        StructuredOutput,
        Both,
    }

    /// The structured output schema of `p`.
    #[derive(Clone, Copy)]
    enum Schema {
        None,
        /// `{}`, which every value matches.
        Any,
        /// `{ "type": "array" }`, which checks only the outer array.
        Array,
    }

    /// What a run left: the tool result entries without the ids and times a run varies, the input and state of the
    /// model-issued call's task and of the nested call's, the nested call's result as the caller got it, and the
    /// host's reports.
    struct Ran {
        results: Vec<JsonValue>,
        task: JsonValue,
        nested_task: Option<JsonValue>,
        nested: Option<JsonValue>,
        reports: Vec<String>,
    }

    /// Run one call of tool `p`, which returns output "x" and `field` nested too deep, with the schema `schema`, as
    /// `how` says.
    async fn run(field: Field, schema: Schema, how: Call) -> Ran {
        let nested = how == Call::Nested;
        let setup = setup();
        let nested_result: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        if nested {
            let nested_result = nested_result.clone();
            add_tool(
                &setup.registry,
                tool(
                    "caller",
                    execute(move |_args, api, call_context| {
                        let nested_result = nested_result.clone();
                        async move {
                            let result = api
                                .execute_tool("p", json!({}), &call_context, None)
                                .await?;
                            *nested_result.lock() = Some(json!({
                                "taskId": result.task_id,
                                "isError": result.is_error,
                                "structuredOutput": result.structured_output,
                                "details": result.details.is_some(),
                                "diagnostics": serde_json::to_value(&result.diagnostics).unwrap(),
                            }));
                            Ok(ToolReturn::Result(ToolExecutionResult {
                                output: text_output("called"),
                                ..Default::default()
                            }))
                        }
                    }),
                    no_extra,
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "p",
                execute(move |_, _, _| async move {
                    let (details, structured_output) = match field {
                        Field::Details => (Some(deep()), None),
                        Field::StructuredOutput => (None, Some(deep())),
                        Field::Both => (Some(deep()), Some(deep())),
                    };
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: text_output("x"),
                        details,
                        structured_output,
                        ..Default::default()
                    }))
                }),
                move |registration| {
                    registration.structured_output_schema = match schema {
                        Schema::None => None,
                        Schema::Any => Some(json!({})),
                        Schema::Array => Some(json!({ "type": "array" })),
                    };
                },
            ),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(move |_call, _api, _context| {
                    let decision = (how == Call::Blocked).then(|| BeforeToolDecision {
                        block: Some("no".to_owned()),
                        ..Default::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                after_tool: Some(Arc::new(|_call, _result, _api, _context| {
                    async { Ok(None) }.boxed()
                })),
            },
            None,
        );
        let called = if nested { "caller" } else { "p" };
        setup
            .faux
            .set_responses(vec![calls(&[(called, json!({}), "c1")]), DONE()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        opened.harness.resume().unwrap();
        assert_eq!(
            submit_and_wait(opened.root.as_ref(), "go").await["status"],
            "done"
        );
        let results = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .map(|entry| {
                let mut entry = serde_json::to_value(entry).unwrap();
                let members = entry.as_object_mut().unwrap();
                for key in ["id", "conversationId", "byTaskId"] {
                    members.remove(key);
                }
                for message in members["model"].as_array_mut().unwrap() {
                    let message = message.as_object_mut().unwrap();
                    message.remove("timestamp");
                    message.remove("durationMs");
                }
                entry
            })
            .collect();
        let harness = opened.harness.as_ref();
        let task = |id| async move {
            let task =
                serde_json::to_value(harness.get_task(TaskId(id), &context()).await.unwrap())
                    .unwrap();
            json!({ "input": task["input"], "state": task["state"] })
        };
        let ran = Ran {
            results,
            task: task(12).await,
            nested_task: if nested { Some(task(14).await) } else { None },
            nested: nested_result.lock().take(),
            reports: setup.reports.lock().iter().map(message).collect(),
        };
        opened.harness.close(&context()).await.unwrap();
        ran
    }

    fn call_input() -> JsonValue {
        json!({ "kind": "model", "assistant": 11, "callId": "c1" })
    }

    const FAULTED: &str = "Maximum call stack size exceeded";

    const NO_SCHEMA: &str =
        "Tool p returned structuredOutput but declares no structuredOutputSchema";

    const NO_STRUCTURED_OUTPUT: &str = "Tool p returned no structuredOutput";

    /// The model-issued call faulted in its settling commit, before it wrote a result.
    fn model_faulted(ran: &Ran, reports: &[&str]) {
        assert_eq!(ran.results, Vec::<JsonValue>::new());
        assert_eq!(
            ran.task,
            json!({
                "input": call_input(),
                "state": {
                    "status": "terminal",
                    "outcome": { "status": "faulted", "error": { "message": FAULTED } },
                },
            })
        );
        assert_eq!(ran.reports, reports);
    }

    /// The model-issued call completed with the output "x" and nothing else.
    fn model_completed(ran: &Ran, reports: &[&str]) {
        assert_eq!(
            ran.results,
            [json!({
                "model": [{
                    "role": "toolResult",
                    "toolCallId": "c1",
                    "toolName": "p",
                    "content": [{ "type": "text", "text": "x" }],
                    "isError": false,
                }],
                "data": { "diagnostics": [] },
                "kind": "pi.tool-result",
            })]
        );
        assert_eq!(
            ran.task,
            json!({
                "input": call_input(),
                "state": {
                    "status": "terminal",
                    "outcome": { "status": "completed", "result": { "kind": "model", "entryId": 13 } },
                },
            })
        );
        assert_eq!(ran.reports, reports);
    }

    #[tokio::test]
    async fn deep_structured_output_of_a_tool_without_a_schema_is_dropped_and_reported() {
        model_completed(
            &run(Field::StructuredOutput, Schema::None, Call::Model).await,
            &[NO_SCHEMA],
        );
    }

    #[tokio::test]
    async fn deep_structured_output_that_matches_the_schema_is_not_stored_for_a_model_issued_call()
    {
        model_completed(
            &run(Field::StructuredOutput, Schema::Any, Call::Model).await,
            &[],
        );
        model_completed(
            &run(Field::StructuredOutput, Schema::Array, Call::Model).await,
            &[],
        );
    }

    #[tokio::test]
    async fn deep_details_fault_the_call_in_its_settling_commit() {
        model_faulted(
            &run(Field::Details, Schema::None, Call::Model).await,
            &[FAULTED],
        );
    }

    #[tokio::test]
    async fn deep_details_of_a_schema_tool_report_the_missing_structured_output_then_fault() {
        model_faulted(
            &run(Field::Details, Schema::Any, Call::Model).await,
            &[NO_STRUCTURED_OUTPUT, FAULTED],
        );
        model_faulted(
            &run(Field::Details, Schema::Array, Call::Model).await,
            &[NO_STRUCTURED_OUTPUT, FAULTED],
        );
    }

    #[tokio::test]
    async fn deep_details_and_structured_output_report_the_missing_schema_then_fault() {
        model_faulted(
            &run(Field::Both, Schema::None, Call::Model).await,
            &[NO_SCHEMA, FAULTED],
        );
    }

    #[tokio::test]
    async fn deep_details_and_structured_output_that_matches_the_schema_fault() {
        model_faulted(
            &run(Field::Both, Schema::Any, Call::Model).await,
            &[FAULTED],
        );
        model_faulted(
            &run(Field::Both, Schema::Array, Call::Model).await,
            &[FAULTED],
        );
    }

    /// The caller's tool result and task, which completes whatever its nested call did.
    fn caller_completed(ran: &Ran) {
        assert_eq!(
            ran.results,
            [json!({
                "model": [{
                    "role": "toolResult",
                    "toolCallId": "c1",
                    "toolName": "caller",
                    "content": [{ "type": "text", "text": "called" }],
                    "isError": false,
                }],
                "data": { "diagnostics": [] },
                "kind": "pi.tool-result",
            })]
        );
        assert_eq!(
            ran.task,
            json!({
                "input": call_input(),
                "state": {
                    "status": "terminal",
                    "outcome": { "status": "completed", "result": { "kind": "model", "entryId": 15 } },
                },
            })
        );
    }

    fn nested_input() -> JsonValue {
        json!({
            "kind": "nested",
            "parent": 12,
            "parentCallId": "c1",
            "key": "1",
            "call": { "type": "toolCall", "id": "c1/1", "name": "p", "arguments": {} },
        })
    }

    /// The nested call faulted in its settling commit, and its caller got a `faulted` result.
    fn nested_faulted(ran: &Ran) {
        caller_completed(ran);
        assert_eq!(
            ran.nested_task,
            Some(json!({
                "input": nested_input(),
                "state": {
                    "status": "terminal",
                    "outcome": { "status": "faulted", "error": { "message": FAULTED } },
                },
            }))
        );
        assert_eq!(
            ran.nested,
            Some(json!({
                "taskId": 14,
                "isError": true,
                "structuredOutput": null,
                "details": false,
                "diagnostics": [{
                    "severity": "error",
                    "code": "faulted",
                    "message": "Tool p failed: Maximum call stack size exceeded",
                }],
            }))
        );
        assert_eq!(ran.reports, [FAULTED]);
    }

    #[tokio::test]
    async fn deep_structured_output_of_a_nested_call_without_a_schema_gives_way_to_the_output() {
        let ran = run(Field::StructuredOutput, Schema::None, Call::Nested).await;
        caller_completed(&ran);
        assert_eq!(
            ran.nested_task,
            Some(json!({
                "input": nested_input(),
                "state": { "status": "terminal", "outcome": { "status": "completed", "result": { "kind": "nested" } } },
            }))
        );
        assert_eq!(
            ran.nested,
            Some(json!({
                "taskId": 14,
                "isError": true,
                "structuredOutput": "x",
                "details": false,
                "diagnostics": [{ "severity": "error", "code": "invalid_structured_output", "message": NO_SCHEMA }],
            }))
        );
        assert_eq!(ran.reports, Vec::<String>::new());
    }

    #[tokio::test]
    async fn deep_structured_output_of_a_nested_call_that_matches_the_schema_faults_it() {
        nested_faulted(&run(Field::StructuredOutput, Schema::Any, Call::Nested).await);
        nested_faulted(&run(Field::StructuredOutput, Schema::Array, Call::Nested).await);
    }

    #[tokio::test]
    async fn deep_details_of_a_nested_call_fault_it() {
        for schema in [Schema::None, Schema::Any, Schema::Array] {
            nested_faulted(&run(Field::Details, schema, Call::Nested).await);
            nested_faulted(&run(Field::Both, schema, Call::Nested).await);
        }
    }

    #[tokio::test]
    async fn a_blocked_call_never_runs_the_tool() {
        for field in [Field::Details, Field::StructuredOutput, Field::Both] {
            for schema in [Schema::None, Schema::Any, Schema::Array] {
                let ran = run(field, schema, Call::Blocked).await;
                assert_eq!(
                    ran.results,
                    [json!({
                        "model": [{
                            "role": "toolResult",
                            "toolCallId": "c1",
                            "toolName": "p",
                            "content": [{ "type": "text", "text": "<harness>\n[error] Tool call blocked: no\n</harness>" }],
                            "isError": true,
                        }],
                        "data": { "diagnostics": [{ "severity": "error", "code": "blocked", "message": "Tool call blocked: no" }] },
                        "kind": "pi.tool-result",
                    })]
                );
                assert_eq!(
                    ran.task,
                    json!({
                        "input": call_input(),
                        "state": {
                            "status": "terminal",
                            "outcome": { "status": "completed", "result": { "kind": "model", "entryId": 13 } },
                        },
                    })
                );
                assert_eq!(ran.reports, Vec::<String>::new());
            }
        }
    }
}
