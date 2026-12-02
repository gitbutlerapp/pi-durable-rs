//! Port of packages/durable/test/harness-park-children.test.ts at upstream 0b251093e.
//!
//! Work a parked tool owns (spec suspendable §2.5, §4.4, §4.5): nested calls started without waiting, tasks created
//! under keys, which children a restart keeps, and submissions that signal a task when they settle.
//!
//! Deviations from upstream:
//! - `executeTool()` with `wait: false` is `execute_tool_started`.
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - Outcomes, settled submissions and stored writes are compared as their JSON; `toHaveProperty` checks the member.
//! - What the `keyed` tool saw is a list of `Ok(task ID)` or `Err(message)`, where upstream mixes IDs and messages.
//! - Waits on Harness progress (`waitFor`) poll in real time (`wait_for`), since the Harness core runs on its own
//!   runtime.
//! - Temporary directories are `tempfile` directories that the tests keep until they end, where upstream removes them
//!   in `afterEach`.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use chord::context::Context;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{Message, StopReason, TextContent, TextOrImageContent, ToolResultMessage};
use pi_durable::entries::TOOL_RESULT_ENTRY;
use pi_durable::harness::define::define_tool;
use pi_durable::harness::live::{LIVE_DOC, LiveState, SlotStatus};
use pi_durable::harness::tool::TOOL_TASK;
use pi_durable::harness::types::{
    CommitValue, ExecuteToolOptions, Harness, SubmissionDraft, ToolExecute, ToolExecutionApi,
    ToolExecutionResult, ToolHooks, ToolPark, ToolRegistration, ToolReplay, ToolReturn,
    ToolTaskOptions, downcast_commit,
};
use pi_durable::signals::{
    SUBMISSION_SETTLED, SignalDefinition, SignalResult, SignalState, SignalToken, define_signal,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    AbortReasonKind, ConversationId, DocArgs, EntryRecord, JoinPolicy, NextTaskState, PhaseHandler,
    Storage, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, WakeReason,
};
use pi_js::AbortReason;
use pi_schema::builders::{obj, str};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::{add_hooks, add_task, add_tool};
use crate::session_support::{ControlledStorage, context, message};
use crate::task_support::{aborted, aborted_with, completed, deferred};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

static DONE: LazyLock<SignalToken> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "test.done".to_owned(),
        version: 1,
        schema: obj([("text", str().into())]).typed::<JsonValue>(),
        migrate: None,
    })
    .expect("a valid signal")
});

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-children-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

async fn sqlite(path: &Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

fn topic() -> JsonValue {
    obj([("topic", str().into())]).into_value()
}

/// A tool's `execute` from an async closure.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

fn tool(name: &str, execute: ToolExecute, replay: Option<ToolReplay>) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: topic(),
        constrained_sampling: None,
        replay,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute,
        cancel: None,
    })
}

fn call(name: &str) -> FauxResponseStep {
    let JsonValue::Object(args) = json!({ "topic": "" }) else {
        unreachable!()
    };
    faux_assistant_message(
        faux_tool_call(
            name,
            args,
            FauxToolCallOptions {
                id: Some("c1".to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
    .into()
}

fn done() -> FauxResponseStep {
    answer("done").into()
}

fn answer(text: &str) -> pi_ai::types::AssistantMessage {
    faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default())
}

/// A faux step that answers `answer` once `gate` resolves.
fn gated(gate: &crate::task_support::Deferred) -> FauxResponseStep {
    let gate = gate.clone();
    FauxResponseStep::async_factory(move |_, _, _, _| {
        let gate = gate.promise.clone();
        async move {
            gate.await.expect("the gate resolves");
            Ok(answer("answer"))
        }
    })
}

fn results(entries: &[EntryRecord]) -> Vec<ToolResultMessage> {
    entries
        .iter()
        .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
        .map(
            |entry| match entry.model.as_ref().and_then(|model| model.first()) {
                Some(Message::ToolResult(result)) => result.clone(),
                other => panic!("expected a tool result, got {other:?}"),
            },
        )
        .collect()
}

fn text(message: Option<&ToolResultMessage>) -> String {
    let Some(message) = message else {
        return String::new();
    };
    message
        .content
        .iter()
        .map(|item| match item {
            TextOrImageContent::Text(text) => text.text.to_string(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// `{ output: [{ type: "text", text }] }`.
fn text_output(text: impl Into<String>) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(
            text.into(),
        ))]),
        ..ToolExecutionResult::default()
    }))
}

/// `{ output: [] }`.
fn no_output() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(Vec::new()),
        ..ToolExecutionResult::default()
    }))
}

/// `String(value)` of a structured output.
fn string_of(value: Option<JsonValue>) -> String {
    match value {
        Some(JsonValue::String(text)) => text,
        Some(other) => pi_js::stringify(&other),
        None => "undefined".to_owned(),
    }
}

fn keyed(key: &str) -> Option<ExecuteToolOptions> {
    Some(ExecuteToolOptions {
        key: Some(key.to_owned()),
        progress: None,
    })
}

fn draft(value: JsonValue) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

async fn open(setup: &ChatSetup, storage: Arc<dyn Storage>) -> OpenedChat {
    let opened = open_chat(storage, setup, OpenChatOptions::default())
        .await
        .unwrap();
    opened.harness.resume().unwrap();
    opened
}

async fn open_memory(setup: &ChatSetup) -> OpenedChat {
    open(setup, Arc::new(MemoryStorage::new())).await
}

/// A nested tool that parks on `Done` under the key `done` until it holds a value, and answers with its text.
fn research() -> ToolRegistration {
    tool(
        "research",
        execute(|args, api, call_context| async move {
            let state = api.read_signal(&DONE, "done", &call_context).await?;
            if let Some(SignalState::Value { value }) = state {
                let topic = args["topic"].as_str().unwrap_or("").to_owned();
                return text_output(format!("{topic}: {}", value["text"].as_str().unwrap_or("")));
            }
            Ok(ToolReturn::park(ToolPark::Sleep {
                checkpoint: None,
                until: None,
                signals: Some(vec![DONE.key("done").unwrap()]),
            }))
        }),
        Some(ToolReplay::Safe),
    )
}

async fn live(harness: &dyn Harness, conversation_id: ConversationId) -> Option<LiveState> {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(conversation_id),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| serde_json::from_value(value.to_value()).expect("pi.live reads as LiveState"))
}

/// The nested calls of the root conversation that are parked, by call ID.
async fn parked_nested(harness: &Arc<dyn Harness>, count: usize) -> IndexMap<String, TaskId> {
    let parked: Arc<Mutex<IndexMap<String, TaskId>>> = Arc::default();
    wait_for(
        || {
            let (harness, parked) = (harness.clone(), parked.clone());
            async move {
                let slots = live(harness.as_ref(), ConversationId(1))
                    .await
                    .and_then(|live| live.nested_tools)
                    .unwrap_or_default();
                let map: IndexMap<String, TaskId> = slots
                    .into_iter()
                    .filter(|slot| slot.progress.status == SlotStatus::Sleeping)
                    .map(|slot| (slot.progress.call_id, slot.task_id))
                    .collect();
                let size = map.len();
                *parked.lock() = map;
                size == count
            }
            .boxed()
        },
        None,
    )
    .await;
    parked.lock().clone()
}

/// A commit of a phase or an abort that moves the task to `next`.
fn commit_next(
    runtime: Arc<dyn pi_durable::types::TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
    call_context: Context,
    next: NextTaskState<JsonValue, JsonValue>,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    async move {
        runtime
            .commit(
                Box::new(move |_tx, _current| async move { Ok(Some(next)) }.boxed()),
                &call_context,
                None,
            )
            .await
    }
    .boxed()
}

type JsonPhase = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

fn phase_to(
    next: impl Fn() -> NextTaskState<JsonValue, JsonValue> + Send + Sync + 'static,
) -> JsonPhase {
    Arc::new(move |_task, runtime, call_context| commit_next(runtime, call_context, next()))
}

/// A task of `phases`, starting at the first, that aborts with reason `test`.
fn json_task(name: &str, phases: Vec<(&str, JsonPhase)>) -> JsonTask {
    let initial = json!({ "phase": phases[0].0 });
    let phases: IndexMap<String, JsonPhase> = phases
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect();
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(initial.clone())),
        phases,
        abort: phase_to(|| aborted_with("test")),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn conversation_owned() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `root.commit((tx) => tx.createTask(task, null, { ownership: { kind: "conversation" } }))`.
async fn create_in(opened: &OpenedChat, task: &JsonTask) -> TaskId {
    let task = task.clone();
    let value = opened
        .root
        .commit(
            Box::new(move |tx| {
                async move {
                    let id = tx
                        .create_task(&task, JsonValue::Null, conversation_owned())
                        .await?;
                    Ok(Box::new(id) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
    downcast_commit::<TaskId>(value).expect("a task ID")
}

async fn is_sleeping(harness: Arc<dyn Harness>, id: TaskId) -> bool {
    harness
        .get_task(id, &context())
        .await
        .unwrap()
        .is_some_and(|task| task.state.status().as_str() == "sleeping")
}

mod nested_calls_without_waiting {
    use super::*;

    #[tokio::test]
    async fn park_on_their_handles_with_policy_any_and_collect_the_results_by_key_across_wakes() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, research(), None);
        let wakes: Arc<Mutex<Vec<Option<WakeReason>>>> = Arc::default();
        let seen = wakes.clone();
        add_tool(
            &setup.registry,
            tool(
                "both",
                execute(move |_args, api, call_context| {
                    let wakes = seen.clone();
                    async move {
                        wakes.lock().push(api.wake());
                        let a = api
                            .execute_tool_started(
                                "research",
                                json!({ "topic": "x" }),
                                &call_context,
                                keyed("a"),
                            )
                            .await?;
                        let b = api
                            .execute_tool_started(
                                "research",
                                json!({ "topic": "y" }),
                                &call_context,
                                keyed("b"),
                            )
                            .await?;
                        let mut done: Vec<TaskId> = api
                            .checkpoint()
                            .map(|checkpoint| {
                                serde_json::from_value(checkpoint["done"].clone()).unwrap()
                            })
                            .unwrap_or_default();
                        if let Some(WakeReason::Tasks { ended }) = api.wake() {
                            for id in ended {
                                if !done.contains(&id) {
                                    done.push(id);
                                }
                            }
                        }
                        let open: Vec<TaskId> = [a.task_id(), b.task_id()]
                            .into_iter()
                            .filter(|id| !done.contains(id))
                            .collect();
                        if !open.is_empty() {
                            return Ok(ToolReturn::park(ToolPark::Wait {
                                checkpoint: Some(json!({ "done": done })),
                                on: open,
                                policy: JoinPolicy::Any,
                            }));
                        }
                        let (ra, rb) =
                            futures::try_join!(a.result(&call_context), b.result(&call_context))?;
                        text_output(format!(
                            "{} + {}",
                            string_of(ra.structured_output),
                            string_of(rb.structured_output)
                        ))
                    }
                }),
                Some(ToolReplay::Safe),
            ),
            None,
        );
        setup.faux.set_responses(vec![call("both"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap();
        let parked = parked_nested(&harness, 2).await;
        wait_for(|| !harness.wake().active, None).await;
        harness
            .signal(
                parked["c1/b"],
                &DONE,
                "done",
                json!({ "text": "bee" }),
                &context(),
            )
            .await
            .unwrap();
        wait_for(
            || {
                let (harness, root_id) = (harness.clone(), root.id());
                async move {
                    live(harness.as_ref(), root_id)
                        .await
                        .and_then(|live| live.tools)
                        .and_then(|tools| tools.first().map(|slot| slot.progress.status))
                        == Some(SlotStatus::Waiting)
                }
                .boxed()
            },
            None,
        )
        .await;
        harness
            .signal(
                parked["c1/a"],
                &DONE,
                "done",
                json!({ "text": "ay" }),
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(
            submission.wait(&context()).await.unwrap().status.as_str(),
            "done"
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(text(results(&entries).first()), "x: ay + y: bee");
        assert_eq!(
            *wakes.lock(),
            vec![
                None,
                Some(WakeReason::Tasks {
                    ended: vec![parked["c1/b"]]
                }),
                Some(WakeReason::Tasks {
                    ended: vec![parked["c1/a"]]
                }),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn need_explicit_keys_after_a_wake_for_nested_calls_and_tasks_alike() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, research(), None);
        let idle = json_task(
            "test.idle",
            vec![("run", phase_to(|| completed(JsonValue::Null)))],
        );
        add_task(
            &setup.registry,
            pi_durable::harness::types::AnyTask::new(idle.clone()),
            None,
        );
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = errors.clone();
        add_tool(
            &setup.registry,
            tool(
                "woken",
                execute(move |_args, api, call_context| {
                    let (errors, idle) = (seen.clone(), idle.clone());
                    async move {
                        if api.wake().is_none() {
                            return Ok(ToolReturn::park(ToolPark::Sleep {
                                checkpoint: None,
                                until: Some(0.0),
                                signals: None,
                            }));
                        }
                        if let Err(error) = api
                            .execute_tool_started(
                                "research",
                                json!({ "topic": "x" }),
                                &call_context,
                                None,
                            )
                            .await
                        {
                            errors.lock().push(message(&error));
                        }
                        let own = TaskOptions::new(TaskOwnership::Task {
                            task_id: api.task_id(),
                        });
                        if let Err(error) = api
                            .create_task(
                                &idle,
                                JsonValue::Null,
                                ToolTaskOptions {
                                    task: own,
                                    key: None,
                                },
                                &call_context,
                            )
                            .await
                        {
                            errors.lock().push(message(&error));
                        }
                        no_output()
                    }
                }),
                None,
            ),
            None,
        );
        setup.faux.set_responses(vec![call("woken"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        root.submit(
            draft(json!({ "type": "input", "content": "go" })),
            &context(),
        )
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
        assert_eq!(
            *errors.lock(),
            vec![
                "Tool call c1 needs explicit keys after a wake",
                "Tool call c1 needs explicit keys after a wake",
            ]
        );
        harness.close(&context()).await.unwrap();
    }
}

mod tasks_created_under_a_key {
    use super::*;

    #[tokio::test]
    async fn return_the_task_a_key_names_and_refuse_another_kind_other_input_or_a_nested_call_s_key()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, research(), None);
        let child = json_task(
            "test.keyed",
            vec![("run", phase_to(|| completed(JsonValue::Null)))],
        );
        add_task(
            &setup.registry,
            pi_durable::harness::types::AnyTask::new(child.clone()),
            None,
        );
        let seen: Arc<Mutex<Vec<Result<TaskId, String>>>> = Arc::default();
        let record = seen.clone();
        add_tool(
            &setup.registry,
            tool(
                "keyed",
                execute(move |_args, api, call_context| {
                    let (seen, child) = (record.clone(), child.clone());
                    async move {
                        let own = |key: &str| ToolTaskOptions {
                            task: TaskOptions::new(TaskOwnership::Task {
                                task_id: api.task_id(),
                            }),
                            key: Some(key.to_owned()),
                        };
                        let attempt = |result: Result<TaskId, AbortReason>| {
                            seen.lock().push(result.map_err(|error| message(&error)));
                        };
                        attempt(
                            api.create_task(&child, json!({ "n": 1 }), own("k"), &call_context)
                                .await,
                        );
                        attempt(
                            api.create_task(&child, json!({ "n": 1 }), own("k"), &call_context)
                                .await,
                        );
                        attempt(
                            api.create_task(&child, json!({ "n": 2 }), own("k"), &call_context)
                                .await,
                        );
                        api.execute_tool_started(
                            "research",
                            json!({ "topic": "x" }),
                            &call_context,
                            keyed("n"),
                        )
                        .await?;
                        attempt(
                            api.create_task(&child, json!({ "n": 1 }), own("n"), &call_context)
                                .await,
                        );
                        attempt(
                            api.execute_tool_started(
                                "research",
                                json!({ "topic": "x" }),
                                &call_context,
                                keyed("k"),
                            )
                            .await
                            .map(|nested| nested.task_id()),
                        );
                        no_output()
                    }
                }),
                None,
            ),
            None,
        );
        setup.faux.set_responses(vec![call("keyed"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        root.submit(
            draft(json!({ "type": "input", "content": "go" })),
            &context(),
        )
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
        let seen = seen.lock().clone();
        let [first, again, refused @ ..] = seen.as_slice() else {
            panic!("the tool made its attempts: {seen:?}");
        };
        // `typeof first` is a number: a task ID.
        assert!(first.is_ok(), "{first:?}");
        assert_eq!(again, first);
        assert_eq!(
            refused,
            [
                Err("Key k of tool call c1 was already used for another call or task".to_owned()),
                Err("Key n of tool call c1 was already used for another call or task".to_owned()),
                Err(
                    "Nested call c1/k was already made with another tool or other arguments"
                        .to_owned()
                ),
            ]
        );
        harness.close(&context()).await.unwrap();
    }
}

mod children_after_a_restart {
    use super::*;

    #[tokio::test]
    async fn keeps_the_children_of_a_parked_replay_unsafe_call() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, research(), None);
        add_tool(
            &setup.registry,
            tool(
                "unsafe",
                execute(|_args, api, call_context| async move {
                    let nested = api
                        .execute_tool_started(
                            "research",
                            json!({ "topic": "x" }),
                            &call_context,
                            keyed("a"),
                        )
                        .await?;
                    if api.wake().is_none() {
                        return Ok(ToolReturn::park(ToolPark::Wait {
                            checkpoint: None,
                            on: vec![nested.task_id()],
                            policy: JoinPolicy::AllSettled,
                        }));
                    }
                    text_output(string_of(
                        nested.result(&call_context).await?.structured_output,
                    ))
                }),
                None,
            ),
            None,
        );
        setup.faux.set_responses(vec![call("unsafe"), done()]);
        let opened = open(&setup, sqlite(&path).await).await;
        let submission_id = opened
            .root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        let parked = parked_nested(&opened.harness, 1).await;
        opened.harness.close(&context()).await.unwrap();
        let opened = open(&setup, sqlite(&path).await).await;
        let child = parked["c1/a"];
        wait_for(|| !opened.harness.wake().active, None).await;
        // Not abandoned: its owner was parked, not cut off while running.
        assert_eq!(
            opened
                .harness
                .get_task(child, &context())
                .await
                .unwrap()
                .map(|task| task.abort_requested),
            Some(false)
        );
        opened
            .harness
            .signal(child, &DONE, "done", json!({ "text": "kept" }), &context())
            .await
            .unwrap();
        let submission = opened
            .harness
            .submission(submission_id, &context())
            .await
            .unwrap()
            .expect("the submission");
        assert_eq!(
            submission.wait(&context()).await.unwrap().status.as_str(),
            "done"
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(text(results(&entries).first()), "x: kept");
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn abandons_the_parked_children_of_a_replay_unsafe_call_cut_off_while_it_ran() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, research(), None);
        let nested_results: Arc<Mutex<Vec<String>>> = Arc::default();
        let recorded = nested_results.clone();
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                after_tool: Some(Arc::new(move |hooked, result, _api, _context| {
                    if hooked.parent.is_some() {
                        recorded.lock().extend(
                            result
                                .diagnostics
                                .iter()
                                .flatten()
                                .map(|diagnostic| diagnostic.message.clone()),
                        );
                    }
                    async { Ok(None) }.boxed()
                })),
                ..ToolHooks::default()
            },
            None,
        );
        let started = deferred::<()>();
        let signal_started = started.clone();
        add_tool(
            &setup.registry,
            tool(
                "unsafe",
                execute(move |_args, api, call_context| {
                    let started = signal_started.clone();
                    async move {
                        api.execute_tool_started(
                            "research",
                            json!({ "topic": "x" }),
                            &call_context,
                            keyed("a"),
                        )
                        .await?;
                        started.resolve(());
                        let signal = call_context
                            .abort_signal()
                            .expect("a call context has a signal")
                            .clone();
                        aborted::<()>(signal).await?;
                        no_output()
                    }
                }),
                None,
            ),
            None,
        );
        setup.faux.set_responses(vec![call("unsafe"), done()]);
        let crashed = open(&setup, sqlite(&path).await).await;
        let submission_id = crashed
            .root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap()
            .id();
        started.promise.clone().await.unwrap();
        let parked = parked_nested(&crashed.harness, 1).await;
        // The process dies here: another one opens the same database.
        let next = open(&setup, sqlite(&path).await).await;
        let submission = next
            .harness
            .submission(submission_id, &context())
            .await
            .unwrap()
            .expect("the submission");
        assert_eq!(
            submission.wait(&context()).await.unwrap().status.as_str(),
            "done"
        );
        let child = next
            .harness
            .wait_for_task(parked["c1/a"], &context())
            .await
            .unwrap();
        assert_eq!(child.abort_reason, Some(AbortReasonKind::Restart));
        assert_eq!(
            serde_json::to_value(child.state.outcome()).unwrap()["status"],
            "aborted"
        );
        assert_eq!(
            *nested_results.lock(),
            vec!["Tool research was parked: its caller ended with a restart"]
        );
        let stored = live(next.harness.as_ref(), next.root.id())
            .await
            .and_then(|live| live.nested_tools);
        assert_eq!(stored, None);
        next.harness.close(&context()).await.unwrap();
        crashed.harness.close(&context()).await.unwrap();
    }
}

mod submissions_that_notify_a_task {
    use super::*;

    /// Sleeps on `SubmissionSettled` under `settled`, then completes with the settled record's status.
    fn waiter() -> JsonTask {
        json_task(
            "test.waiter",
            vec![
                (
                    "sleep",
                    phase_to(|| NextTaskState::Sleeping {
                        checkpoint: json!({ "phase": "woke" }),
                        until: None,
                        signals: Some(vec![SUBMISSION_SETTLED.to_any().key("settled").unwrap()]),
                    }),
                ),
                (
                    "woke",
                    Arc::new(|_task, runtime, call_context| {
                        async move {
                            let state = runtime
                                .read_signal(&SUBMISSION_SETTLED.to_any(), "settled", &call_context)
                                .await?;
                            let status = match state {
                                Some(SignalState::Value { value }) => value["status"].clone(),
                                _ => JsonValue::Null,
                            };
                            commit_next(runtime, call_context, completed(status)).await
                        }
                        .boxed()
                    }),
                ),
            ],
        )
    }

    fn any(task: &JsonTask) -> pi_durable::harness::types::AnyTask {
        pi_durable::harness::types::AnyTask::new(task.clone())
    }

    /// Every stored batch, as JSON.
    fn commits(storage: &ControlledStorage) -> Vec<Vec<JsonValue>> {
        storage
            .commits
            .lock()
            .iter()
            .map(|batch| {
                batch
                    .iter()
                    .map(|write| serde_json::to_value(write).unwrap())
                    .collect()
            })
            .collect()
    }

    /// Whether `write` stores submission `id` with status `done`.
    fn settles(write: &JsonValue, id: pi_durable::types::SubmissionId) -> bool {
        write["type"] == "submission"
            && write["value"]["id"] == json!(id)
            && write["value"]["status"] == "done"
    }

    fn writes_task(write: &JsonValue, id: TaskId) -> bool {
        write["type"] == "task" && write["value"]["id"] == json!(id)
    }

    #[tokio::test]
    async fn deliver_submissionsettled_in_the_commit_that_settles_the_submission() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let waiter_task = waiter();
        add_task(&setup.registry, any(&waiter_task), None);
        let gate = deferred::<()>();
        setup.faux.set_responses(vec![gated(&gate)]);
        let storage = Arc::new(ControlledStorage::new());
        let opened = open(&setup, storage.clone()).await;
        let waiter = create_in(&opened, &waiter_task).await;
        let harness = opened.harness.clone();
        wait_for(|| is_sleeping(harness.clone(), waiter).boxed(), None).await;
        let submission = opened
            .root
            .submit(
                draft(json!({
                    "type": "input",
                    "content": "go",
                    "notify": { "taskId": waiter, "key": "settled" },
                })),
                &context(),
            )
            .await
            .unwrap();
        gate.resolve(());
        assert_eq!(
            submission.wait(&context()).await.unwrap().status.as_str(),
            "done"
        );
        assert_eq!(
            serde_json::to_value(
                opened
                    .harness
                    .wait_for_task(waiter, &context())
                    .await
                    .unwrap()
                    .state
                    .outcome()
            )
            .unwrap(),
            json!({ "status": "completed", "result": "done" })
        );
        // One batch settles the submission and stores the signal in the waiter.
        let commits = commits(&storage);
        let settling = commits
            .iter()
            .find(|batch| batch.iter().any(|write| settles(write, submission.id())));
        let signalled =
            settling.and_then(|batch| batch.iter().find(|write| writes_task(write, waiter)));
        let memos = signalled.map(|write| &write["value"]["memos"]);
        assert!(
            memos.is_some_and(|memos| memos
                .get("pi.signal.pi.submission-settled/settled")
                .is_some()),
            "{memos:?}"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn deliver_it_for_a_submission_created_settled_before_the_task_ran_which_then_wakes_at_once()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let opened = open_memory(&setup).await;
        let waiter_task = waiter();
        // Blocked until its definition is installed, so it has not run when the write settles at its admission.
        let waiter = create_in(&opened, &waiter_task).await;
        let write = opened
            .root
            .submit(
                draft(json!({
                    "type": "write",
                    "entry": { "kind": "test.note", "data": "hi" },
                    "notify": { "taskId": waiter, "key": "settled" },
                })),
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(write.status(&context()).await.unwrap()).unwrap()["status"],
            "done"
        );
        assert_eq!(
            opened
                .harness
                .get_task(waiter, &context())
                .await
                .unwrap()
                .and_then(|task| task.started_at),
            None
        );
        add_task(&setup.registry, any(&waiter_task), None);
        assert_eq!(
            serde_json::to_value(
                opened
                    .harness
                    .wait_for_task(waiter, &context())
                    .await
                    .unwrap()
                    .state
                    .outcome()
            )
            .unwrap(),
            json!({ "status": "completed", "result": "done" })
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn compose_in_one_commit_two_queued_writes_placed_together_signal_one_task_under_two_keys()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let gate = deferred::<()>();
        setup.faux.set_responses(vec![gated(&gate)]);
        let storage = Arc::new(ControlledStorage::new());
        let opened = open(&setup, storage.clone()).await;
        let two = json_task(
            "test.two-keys",
            vec![
                (
                    "sleep",
                    phase_to(|| NextTaskState::Sleeping {
                        checkpoint: json!({ "phase": "woke" }),
                        until: None,
                        signals: Some(vec![
                            SUBMISSION_SETTLED.to_any().key("one").unwrap(),
                            SUBMISSION_SETTLED.to_any().key("two").unwrap(),
                        ]),
                    }),
                ),
                ("woke", phase_to(|| completed(JsonValue::Null))),
            ],
        );
        add_task(&setup.registry, any(&two), None);
        let waiter = create_in(&opened, &two).await;
        let harness = opened.harness.clone();
        wait_for(|| is_sleeping(harness.clone(), waiter).boxed(), None).await;
        // Busy: the writes, which the model sees, queue until the run's final boundary places both.
        let run = opened
            .root
            .submit(
                draft(json!({ "type": "input", "content": "go" })),
                &context(),
            )
            .await
            .unwrap();
        let note = |key: &str| {
            opened.root.submit(
                draft(json!({
                    "type": "write",
                    "entry": { "kind": "test.note", "model": [{ "role": "user", "content": key, "timestamp": 0 }] },
                    "notify": { "taskId": waiter, "key": key },
                })),
                &context(),
            )
        };
        let one = note("one").await.unwrap();
        let two = note("two").await.unwrap();
        gate.resolve(());
        run.wait(&context()).await.unwrap();
        assert_eq!(
            [
                one.wait(&context()).await.unwrap().status.as_str(),
                two.wait(&context()).await.unwrap().status.as_str(),
            ],
            ["done", "done"]
        );
        let commits = commits(&storage);
        let placing = commits
            .iter()
            .find(|batch| batch.iter().any(|write| settles(write, two.id())));
        // Both placed in this batch, and the waiter written once: one transaction composed both deliveries.
        assert_eq!(
            placing.map(|batch| batch.iter().any(|write| settles(write, one.id()))),
            Some(true)
        );
        let writes: Vec<&JsonValue> = placing
            .map(|batch| {
                batch
                    .iter()
                    .filter(|write| writes_task(write, waiter))
                    .collect()
            })
            .unwrap_or_default();
        assert_eq!(writes.len(), 1);
        let memos: Vec<String> = writes[0]["value"]["memos"]
            .as_object()
            .map(|memos| memos.keys().cloned().collect())
            .unwrap_or_default();
        assert_eq!(
            memos,
            [
                "pi.signal.pi.submission-settled/one",
                "pi.signal.pi.submission-settled/two"
            ]
        );
        opened
            .harness
            .wait_for_task(waiter, &context())
            .await
            .unwrap();
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn refuse_a_delivery_of_submissionsettled_that_is_no_settled_record() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let waiter_task = waiter();
        add_task(&setup.registry, any(&waiter_task), None);
        let opened = open_memory(&setup).await;
        let waiter = create_in(&opened, &waiter_task).await;
        let settled = SUBMISSION_SETTLED.to_any();
        let signal = |value: JsonValue| {
            opened
                .harness
                .signal(waiter, &settled, "settled", value, &context())
        };
        assert_eq!(signal(json!(17)).await.unwrap(), SignalResult::Invalid);
        // A done input without its entry and answer is no settled record either.
        let partial = json!({ "id": 2, "conversationId": 1, "type": "input", "status": "done" });
        assert_eq!(signal(partial).await.unwrap(), SignalResult::Invalid);
        let bad_entry = json!({
            "id": 2,
            "conversationId": 1,
            "type": "input",
            "status": "unanswered",
            "reason": "x",
            "entry": "e1",
        });
        assert_eq!(signal(bad_entry).await.unwrap(), SignalResult::Invalid);
        opened.harness.abort_task(waiter, &context()).await.unwrap();
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settle_without_failing_when_the_task_to_notify_is_gone() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.faux.set_responses(vec![answer("answer").into()]);
        let opened = open_memory(&setup).await;
        let submission = opened
            .root
            .submit(
                draft(json!({
                    "type": "input",
                    "content": "go",
                    "notify": { "taskId": 999_999, "key": "settled" },
                })),
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(
            submission.wait(&context()).await.unwrap().status.as_str(),
            "done"
        );
        opened.harness.close(&context()).await.unwrap();
    }
}
