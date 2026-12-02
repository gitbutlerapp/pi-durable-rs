//! Port of packages/durable/test/harness-tool-parks.test.ts at upstream 0b251093e.
//!
//! Tools that park (spec suspendable §4): a sleep on signals or time, a wait on owned tasks, the parked slot, the run
//! after the wake, invalid parks, cleanup through `cancel`, recovery, and wrappers.
//!
//! Deviations from upstream:
//! - "ends the call with an invalid_park result" covers the parks a `ToolPark` can hold, `empty` and `unowned`:
//!   upstream's `unknown` (kind `nap`) and `result` (a park with a result field) are not values of the type, which
//!   is why parks.rs drops those checks.
//! - The `cancel` that checks its context's abort signal records what it saw; the test asserts it after the run,
//!   where upstream's `expect` throws inside `cancel`.
//! - Task states, slots, results and checkpoints are compared as their JSON with numbers written as JavaScript writes
//!   them ([`js`]).
//! - `{ cwd: "/work" } as ExecutionEnv` is a `NodeExecutionEnv` with that `cwd`, which runs nothing here.
//! - Waits on Harness progress (`waitFor`) poll in real time (`wait_for`), since the Harness core runs on its own
//!   runtime.
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - The Rust-only `deep_checkpoints::a_park_whose_commit_finds_the_call_abort_marked_cleans_up_with_the_checkpoint`
//!   runs its body after the open through `Harness::run_on_core`, as an upstream test body runs on the Harness's
//!   event loop: a caller off the core is only resumed before the core's next step (PORTING.md, "Runtime"), and the
//!   root's abort must come before the generation's next turn.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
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
use pi_ai::types::{
    AssistantContent, Message, StopReason, TextContent, TextOrImageContent, ToolResultMessage,
};
use pi_durable::entries::TOOL_RESULT_ENTRY;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable::harness::define::{define_extension, define_tool, wrap_tool};
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::types::OutputChunk;
use pi_durable::harness::types::{
    AnyTask, ExecuteToolOptions, Extension, Harness, Submission, SubmissionDraft, ToolCancel,
    ToolDiagnostic, ToolExecute, ToolExecutionApi, ToolExecutionResult, ToolPark, ToolRegistration,
    ToolReplay, ToolReturn, ToolTaskOptions,
};
use pi_durable::signals::{
    SignalDefinition, SignalResult, SignalState, SignalToken, define_signal,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationId, DocArgs, EntryRecord, JoinPolicy, NextTaskState, PhaseHandler, Storage,
    SubmissionId, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, WakeReason,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj, str};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatEnv, ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::{add_task, add_tool};
use crate::session_support::{assert_match_object, context, message, plain_error};
use crate::task_support::{aborted, aborted_with, completed, deferred};

static DONE: LazyLock<SignalToken> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "test.done".to_owned(),
        version: 1,
        schema: obj([("text", str().into())]).typed::<JsonValue>(),
        migrate: None,
    })
    .expect("a valid signal")
});

/// `value` with its numbers as JavaScript writes them, so `1000.0` equals `1000`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(value)).unwrap()
}

fn to_js<T: serde::Serialize>(value: &T) -> JsonValue {
    js(&serde_json::to_value(value).unwrap())
}

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-parks-")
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

/// `Date.now()`.
fn date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

/// A tool's `execute` from an async closure.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

/// A tool's `cancel` from an async closure.
fn cancel<F, Fut>(f: F) -> ToolCancel
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

/// What `tool()` takes beyond the name and `execute`: `replay` and `cancel` (upstream's `extra`).
#[derive(Clone, Default)]
struct Extra {
    replay: Option<ToolReplay>,
    cancel: Option<ToolCancel>,
}

fn tool(name: &str, execute: ToolExecute, extra: Extra) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
        constrained_sampling: None,
        replay: extra.replay,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute,
        cancel: extra.cancel,
    })
}

fn safe() -> Extra {
    Extra {
        replay: Some(ToolReplay::Safe),
        cancel: None,
    }
}

fn with_cancel(cancel: ToolCancel) -> Extra {
    Extra {
        replay: None,
        cancel: Some(cancel),
    }
}

fn tool_call(name: &str, id: &str) -> AssistantContent {
    faux_tool_call(
        name,
        serde_json::Map::new(),
        FauxToolCallOptions {
            id: Some(id.to_owned()),
        },
    )
    .into()
}

fn calls(list: Vec<AssistantContent>) -> FauxResponseStep {
    faux_assistant_message(
        list,
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
    .into()
}

fn call(name: &str) -> FauxResponseStep {
    calls(vec![tool_call(name, "c1")])
}

fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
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

#[track_caller]
fn assert_contains(found: &str, expected: &str) {
    assert!(
        found.contains(expected),
        "expected {expected:?} in {found:?}"
    );
}

/// `{ output: [{ type: "text", text }] }`.
fn text_output(text: impl Into<String>) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(text.into()))].into()),
        ..ToolExecutionResult::default()
    }))
}

/// `{ output: [] }`.
fn no_output() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(Vec::new().into()),
        ..ToolExecutionResult::default()
    }))
}

/// `{}`.
fn empty_result() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult::default()))
}

fn sleep_on(key: &str, checkpoint: Option<JsonValue>) -> ToolPark {
    ToolPark::Sleep {
        checkpoint: checkpoint.map(pi_js::DropDeep),
        until: None,
        signals: Some(vec![DONE.key(key).unwrap()]),
    }
}

fn diagnostic(severity: &str, text: &str) -> ToolDiagnostic {
    serde_json::from_value(json!({ "severity": severity, "message": text })).expect("a diagnostic")
}

async fn live(harness: &dyn Harness, conversation_id: ConversationId) -> Option<JsonValue> {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(conversation_id),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| js(&value.to_value()))
}

/// The first tool slot of the root conversation.
async fn slot_of(harness: &dyn Harness) -> Option<JsonValue> {
    live(harness, ConversationId(1))
        .await
        .and_then(|live| live.get("tools")?.get(0).cloned())
}

fn task_id_of(slot: &JsonValue) -> Option<TaskId> {
    serde_json::from_value(slot.get("taskId")?.clone()).ok()
}

async fn task_json(harness: &dyn Harness, id: TaskId) -> JsonValue {
    to_js(&harness.get_task(id, &context()).await.unwrap())
}

/// The tool task of the first slot, once it is `status`.
async fn parked_task_with(harness: &Arc<dyn Harness>, status: &'static str) -> TaskId {
    let id: Arc<Mutex<Option<TaskId>>> = Arc::default();
    wait_for(
        || {
            let (harness, id) = (harness.clone(), id.clone());
            async move {
                let found = slot_of(harness.as_ref())
                    .await
                    .as_ref()
                    .and_then(task_id_of);
                *id.lock() = found;
                match found {
                    Some(found) => {
                        task_json(harness.as_ref(), found).await["state"]["status"] == status
                    }
                    None => false,
                }
            }
            .boxed()
        },
        None,
    )
    .await;
    id.lock().expect("a tool task")
}

async fn parked_task(harness: &Arc<dyn Harness>) -> TaskId {
    parked_task_with(harness, "sleeping").await
}

/// What one run of a parking tool saw.
#[derive(Debug, Clone, PartialEq)]
struct Run {
    wake: Option<WakeReason>,
    checkpoint: Option<JsonValue>,
}

type Runs = Arc<Mutex<Vec<Run>>>;

fn seen(api: &dyn ToolExecutionApi) -> Run {
    Run {
        wake: api.wake(),
        checkpoint: api.checkpoint().map(|checkpoint| js(&checkpoint)),
    }
}

fn run(wake: Option<WakeReason>, checkpoint: Option<JsonValue>) -> Run {
    Run { wake, checkpoint }
}

fn signal_wake(key: &str) -> Option<WakeReason> {
    Some(WakeReason::Signal {
        signal: "test.done".to_owned(),
        key: key.to_owned(),
    })
}

/// A tool that reports, then parks on `Done` until the key holds a value, and answers with it.
fn signal_tool(runs: Runs, extra: Extra) -> ToolRegistration {
    tool(
        "ci",
        execute(move |_args, api, call_context| {
            let runs = runs.clone();
            async move {
                let count = {
                    let mut runs = runs.lock();
                    runs.push(seen(api.as_ref()));
                    runs.len()
                };
                let state = api.read_signal(&DONE, "done", &call_context).await?;
                if let Some(SignalState::Value { value }) = state {
                    return text_output(value["text"].as_str().unwrap_or(""));
                }
                api.output(OutputChunk::Text("started\n"), None)?;
                api.diagnostic(diagnostic("info", &format!("run {count}")))?;
                api.details(json!({ "build": count }), &call_context)
                    .await?;
                Ok(ToolReturn::park(sleep_on(
                    "done",
                    Some(json!({ "build": count })),
                )))
            }
        }),
        extra,
    )
}

fn setup() -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions::default())
}

async fn open_with(
    setup: &ChatSetup,
    storage: Arc<dyn Storage>,
    env: Option<ChatEnv>,
) -> OpenedChat {
    let opened = open_chat(storage, setup, OpenChatOptions { env })
        .await
        .unwrap();
    opened.harness.resume().unwrap();
    opened
}

async fn open(setup: &ChatSetup, storage: Arc<dyn Storage>) -> OpenedChat {
    open_with(setup, storage, None).await
}

async fn open_memory(setup: &ChatSetup) -> OpenedChat {
    open(setup, Arc::new(MemoryStorage::new())).await
}

async fn wait_status(submission: &dyn Submission) -> String {
    submission
        .wait(&context())
        .await
        .unwrap()
        .status
        .as_str()
        .to_owned()
}

async fn wait_submission(harness: &dyn Harness, id: SubmissionId) -> String {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission");
    wait_status(submission.as_ref()).await
}

fn reports(setup: &ChatSetup) -> Vec<String> {
    setup.reports.lock().iter().map(message).collect()
}

async fn signal(harness: &dyn Harness, id: TaskId, key: &str, text: &str) -> SignalResult {
    harness
        .signal(id, &DONE, key, json!({ "text": text }), &context())
        .await
        .unwrap()
}

async fn first_result(root: &dyn pi_durable::harness::types::Conversation) -> ToolResultMessage {
    let entries = all_entries(root, None).await.unwrap();
    results(&entries).into_iter().next().expect("a tool result")
}

mod parking_on_a_signal {
    use super::*;

    #[tokio::test]
    async fn holds_no_invocation_shows_the_slot_sleeping_without_output_and_runs_again_once_woken()
    {
        let setup = setup();
        let runs: Runs = Arc::default();
        add_tool(
            &setup.registry,
            signal_tool(runs.clone(), Extra::default()),
            None,
        );
        setup.faux.set_responses(vec![call("ci"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = parked_task(&harness).await;
        assert_eq!(
            task_json(harness.as_ref(), id).await["state"],
            json!({
                "status": "sleeping",
                "checkpoint": {
                    "phase": "parked",
                    "arguments": {},
                    "replay": "unsafe",
                    "checkpoint": { "build": 1 },
                },
                "signals": [to_js(&DONE.key("done").unwrap())],
            })
        );
        // Details and diagnostics stay, the output goes.
        let slot = slot_of(harness.as_ref()).await.expect("a slot");
        assert_match_object(
            &slot,
            &json!({
                "status": "sleeping",
                "details": { "build": 1 },
                "diagnostics": [{ "severity": "info", "message": "run 1" }],
            }),
        );
        assert_eq!(slot.get("output"), None);
        wait_for(|| !harness.wake().active, None).await;
        assert_eq!(to_js(&harness.wake()), json!({ "active": false }));

        assert_eq!(
            signal(harness.as_ref(), id, "done", "passed").await,
            SignalResult::Delivered
        );
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(
            *runs.lock(),
            vec![
                run(None, None),
                run(signal_wake("done"), Some(json!({ "build": 1 }))),
            ]
        );
        let result = first_result(root.as_ref()).await;
        // The result keeps the details and diagnostics the parked run reported.
        assert_match_object(
            &to_js(&result),
            &json!({ "isError": false, "details": { "build": 1 } }),
        );
        assert_eq!(
            text(Some(&result)),
            "passed|<harness>\n[info] run 1\n</harness>"
        );
        assert!(result.duration_ms.expect("a duration") >= 0.0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn parks_on_time_and_wakes_with_reason_time() {
        let setup = setup();
        let clock = Arc::new(Mutex::new(1_000.0));
        {
            let clock = clock.clone();
            setup.set_now(move || *clock.lock());
        }
        let wakes: Arc<Mutex<Vec<Option<WakeReason>>>> = Arc::default();
        {
            let wakes = wakes.clone();
            add_tool(
                &setup.registry,
                tool(
                    "poll",
                    execute(move |_args, api, _context| {
                        let wakes = wakes.clone();
                        async move {
                            wakes.lock().push(api.wake());
                            if api.wake().is_none() {
                                Ok(ToolReturn::park(ToolPark::Sleep {
                                    checkpoint: None,
                                    until: Some(api.now()? + 500.0),
                                    signals: None,
                                }))
                            } else {
                                no_output()
                            }
                        }
                    }),
                    Extra::default(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("poll"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        parked_task(&harness).await;
        wait_for(
            || {
                let wake = harness.wake();
                wake.at == Some(1_500.0) && !wake.active
            },
            None,
        )
        .await;
        *clock.lock() = 1_500.0;
        harness.resume().unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(*wakes.lock(), vec![None, Some(WakeReason::Time)]);
        let result = first_result(root.as_ref()).await;
        // The span from the call's first run to its result, on the Harness clock.
        assert_eq!(result.duration_ms, Some(500.0));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stays_parked_across_reopen_running_no_tool_code_and_wakes_on_a_later_delivery() {
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let runs: Runs = Arc::default();
        add_tool(
            &setup.registry,
            signal_tool(runs.clone(), Extra::default()),
            None,
        );
        setup.faux.set_responses(vec![call("ci"), done()]);
        let opened = open(&setup, sqlite(&path).await).await;
        let submission_id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let id = parked_task(&opened.harness).await;
        opened.harness.close(&context()).await.unwrap();
        let opened = open(&setup, sqlite(&path).await).await;
        wait_for(|| !opened.harness.wake().active, None).await;
        assert_eq!(runs.lock().len(), 1);
        signal(opened.harness.as_ref(), id, "done", "later").await;
        assert_eq!(
            wait_submission(opened.harness.as_ref(), submission_id).await,
            "done"
        );
        assert_eq!(runs.lock().len(), 2);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod parking_nested_calls {
    use super::*;

    /// What the caller got from its nested call.
    #[derive(Debug, Clone)]
    struct Nested {
        is_error: bool,
        duration_ms: Option<f64>,
    }

    #[tokio::test]
    async fn parks_a_nested_call_shown_sleeping_while_its_caller_awaits_it_and_returns_its_result_once_woken()
     {
        let setup = setup();
        // A clock that runs, as progress pacing needs, and jumps two seconds while the call is parked.
        let offset = Arc::new(Mutex::new(0.0));
        {
            let offset = offset.clone();
            setup.set_now(move || date_now() + *offset.lock());
        }
        let runs: Runs = Arc::default();
        add_tool(
            &setup.registry,
            signal_tool(runs.clone(), Extra::default()),
            None,
        );
        let nested: Arc<Mutex<Option<Nested>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "outer",
                    execute(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            let result = api
                                .execute_tool(
                                    "ci",
                                    json!({}),
                                    &call_context,
                                    Some(ExecuteToolOptions {
                                        key: Some("ci".to_owned()),
                                        progress: None,
                                    }),
                                )
                                .await?;
                            *nested.lock() = Some(Nested {
                                is_error: result.is_error,
                                duration_ms: result.duration_ms,
                            });
                            let output = match result.structured_output {
                                Some(JsonValue::String(text)) => text,
                                Some(other) => pi_js::stringify(&other),
                                None => "undefined".to_owned(),
                            };
                            text_output(output)
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("outer"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let inner: Arc<Mutex<Option<TaskId>>> = Arc::default();
        wait_for(
            || {
                let (harness, inner, root_id) = (harness.clone(), inner.clone(), root.id());
                async move {
                    let slot = live(harness.as_ref(), root_id)
                        .await
                        .and_then(|live| live.get("nestedTools")?.get(0).cloned());
                    *inner.lock() = slot.as_ref().and_then(task_id_of);
                    slot.is_some_and(|slot| slot["status"] == "sleeping")
                }
                .boxed()
            },
            None,
        )
        .await;
        *offset.lock() = 2_000.0;
        let inner = inner.lock().expect("a nested task");
        signal(harness.as_ref(), inner, "done", "nested passed").await;
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        let nested = nested.lock().clone().expect("the nested result");
        assert!(!nested.is_error);
        assert!(
            nested.duration_ms.expect("a duration") >= 2_000.0,
            "{nested:?}"
        );
        let result = first_result(root.as_ref()).await;
        assert_eq!(text(Some(&result)), "nested passed");
        assert_eq!(runs.lock().len(), 2);
        harness.close(&context()).await.unwrap();
    }
}

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type JsonPhase = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// A phase or abort handler that commits `next`.
fn phase_to(
    next: impl Fn() -> NextTaskState<JsonValue, JsonValue> + Send + Sync + 'static,
) -> JsonPhase {
    let next = Arc::new(next);
    Arc::new(move |_task, runtime, call_context| {
        let next = next.clone();
        async move {
            runtime
                .commit(
                    Box::new(move |_tx, _current| async move { Ok(Some(next())) }.boxed()),
                    &call_context,
                    None,
                )
                .await
        }
        .boxed() as BoxFuture<'static, Result<(), AbortReason>>
    })
}

mod parking_on_tasks {
    use super::*;

    #[tokio::test]
    async fn waits_for_a_child_it_owns_with_policy_any_and_runs_again_with_the_ended_task_in_its_wake()
     {
        let setup = setup();
        let phases: IndexMap<String, JsonPhase> = [
            (
                "sleep".to_owned(),
                phase_to(|| NextTaskState::Sleeping {
                    checkpoint: json!({ "phase": "done" }),
                    until: None,
                    signals: Some(vec![DONE.key("child").unwrap()]),
                }),
            ),
            (
                "done".to_owned(),
                phase_to(|| completed(json!("child done"))),
            ),
        ]
        .into_iter()
        .collect();
        let child: JsonTask = define_task(TaskDefinition {
            name: "test.child".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "sleep" }))),
            phases,
            abort: phase_to(|| aborted_with("test")),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task");
        add_task(&setup.registry, AnyTask::new(child.clone()), None);
        let created: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let wakes: Arc<Mutex<Vec<Option<WakeReason>>>> = Arc::default();
        {
            let (created, wakes) = (created.clone(), wakes.clone());
            add_tool(
                &setup.registry,
                tool(
                    "spawn",
                    execute(move |_args, api, call_context| {
                        let (created, wakes, child) =
                            (created.clone(), wakes.clone(), child.clone());
                        async move {
                            wakes.lock().push(api.wake());
                            if api.wake().is_some() {
                                return text_output("joined");
                            }
                            let id = api
                                .create_task(
                                    &child,
                                    JsonValue::Null,
                                    ToolTaskOptions {
                                        task: TaskOptions::new(TaskOwnership::Task {
                                            task_id: api.task_id(),
                                        }),
                                        key: None,
                                    },
                                    &call_context,
                                )
                                .await?;
                            *created.lock() = Some(id);
                            Ok(ToolReturn::park(ToolPark::Wait {
                                checkpoint: None,
                                on: vec![id],
                                policy: JoinPolicy::Any,
                            }))
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("spawn"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        parked_task_with(&harness, "waiting").await;
        assert_eq!(
            slot_of(harness.as_ref()).await.expect("a slot")["status"],
            "waiting"
        );
        let child = created.lock().expect("the child");
        signal(harness.as_ref(), child, "child", "go").await;
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(
            *wakes.lock(),
            vec![None, Some(WakeReason::Tasks { ended: vec![child] })]
        );
        harness.close(&context()).await.unwrap();
    }
}

mod invalid_parks {
    use super::*;

    #[tokio::test]
    async fn ends_the_call_with_an_invalid_park_result_through_aftertool_and_fails_its_task() {
        let parks = [
            (
                "empty",
                ToolPark::Sleep {
                    checkpoint: None,
                    until: None,
                    signals: None,
                },
            ),
            (
                "unowned",
                ToolPark::Wait {
                    checkpoint: None,
                    on: vec![TaskId(1)],
                    policy: JoinPolicy::Any,
                },
            ),
        ];
        for (name, returned) in parks {
            let setup = setup();
            add_tool(
                &setup.registry,
                tool(
                    name,
                    execute(move |_args, _api, _context| {
                        let returned = returned.clone();
                        async move { Ok(ToolReturn::park(returned)) }
                    }),
                    Extra::default(),
                ),
                None,
            );
            setup.faux.set_responses(vec![call(name), done()]);
            let OpenedChat { harness, root } = open_memory(&setup).await;
            let submission = root.submit(input("go"), &context()).await.unwrap();
            assert_eq!(wait_status(submission.as_ref()).await, "done");
            let result = first_result(root.as_ref()).await;
            assert!(result.is_error);
            assert_contains(
                &text(Some(&result)),
                &format!("Tool {name} returned an invalid park"),
            );
            let id = slot_of(harness.as_ref())
                .await
                .as_ref()
                .and_then(task_id_of);
            assert_eq!(id, None);
            harness.close(&context()).await.unwrap();
        }
    }
}

mod invalid_parks_the_commit_refuses {
    use super::*;

    #[tokio::test]
    async fn ends_a_call_that_sleeps_again_on_the_key_that_woke_it_with_invalid_park() {
        let setup = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        {
            let runs = runs.clone();
            add_tool(
                &setup.registry,
                tool(
                    "again",
                    execute(move |_args, _api, _context| {
                        runs.fetch_add(1, Ordering::SeqCst);
                        async { Ok(ToolReturn::park(sleep_on("k", None))) }
                    }),
                    Extra::default(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("again"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = parked_task(&harness).await;
        signal(harness.as_ref(), id, "k", "x").await;
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        let result = first_result(root.as_ref()).await;
        assert_contains(&text(Some(&result)), "it already woke a wait");
        assert_match_object(
            &task_json(harness.as_ref(), id).await["state"],
            &json!({ "outcome": { "status": "failed" } }),
        );
        harness.close(&context()).await.unwrap();
    }
}

mod cancel {
    use super::*;

    #[tokio::test]
    async fn runs_when_a_parked_call_is_aborted_with_the_park_s_checkpoint_and_the_environment_and_the_call_ends_aborted()
     {
        let setup = setup();
        let runs: Runs = Arc::default();
        let cancels: Runs = Arc::default();
        let envs: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        {
            let (cancels, envs) = (cancels.clone(), envs.clone());
            add_tool(
                &setup.registry,
                signal_tool(
                    runs,
                    with_cancel(cancel(move |_args, api, _context| {
                        cancels.lock().push(seen(api.as_ref()));
                        envs.lock().push(api.env().map(|env| env.cwd().to_owned()));
                        async { Ok(()) }
                    })),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("ci"), done()]);
        let env = Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: "/work".to_owned(),
            shell_path: None,
            shell_env: None,
            watch: None,
        }));
        let OpenedChat { harness, root } = open_with(
            &setup,
            Arc::new(MemoryStorage::new()),
            Some(ChatEnv::Env(env)),
        )
        .await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        parked_task(&harness).await;
        root.abort(&context(), None).await.unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "unanswered");
        assert_eq!(
            *cancels.lock(),
            vec![run(None, Some(json!({ "build": 1 })))]
        );
        assert_eq!(*envs.lock(), vec![Some("/work".to_owned())]);
        let result = first_result(root.as_ref()).await;
        assert_contains(&text(Some(&result)), "Tool ci was aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_also_under_restartlimit_1_and_a_throw_from_it_is_reported_while_the_call_still_ends_aborted()
     {
        let setup = setup();
        setup.settings.lock().restart_limit = Some(1.0);
        let cancels = Arc::new(AtomicUsize::new(0));
        {
            let cancels = cancels.clone();
            add_tool(
                &setup.registry,
                signal_tool(
                    Arc::default(),
                    with_cancel(cancel(move |_args, _api, _context| {
                        cancels.fetch_add(1, Ordering::SeqCst);
                        async { Err(plain_error("cancel failed")) }
                    })),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("ci"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = parked_task(&harness).await;
        root.abort(&context(), None).await.unwrap();
        submission.wait(&context()).await.unwrap();
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
        assert_match_object(
            &task_json(harness.as_ref(), id).await["state"],
            &json!({ "outcome": { "status": "aborted" } }),
        );
        assert!(
            reports(&setup).contains(&"cancel failed".to_owned()),
            "{:?}",
            reports(&setup)
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_after_an_abort_that_cut_off_a_woken_run_which_cleans_up_through_its_context_too()
    {
        let setup = setup();
        let cancels: Runs = Arc::default();
        let running = deferred::<()>();
        let cleaned: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let (cancels, running, cleaned) = (cancels.clone(), running.clone(), cleaned.clone());
            add_tool(
                &setup.registry,
                tool(
                    "ci",
                    execute(move |_args, api, call_context| {
                        let (running, cleaned) = (running.clone(), cleaned.clone());
                        async move {
                            if api.wake().is_none() {
                                return Ok(ToolReturn::park(sleep_on(
                                    "done",
                                    Some(json!("first")),
                                )));
                            }
                            running.resolve(());
                            let signal = call_context.abort_signal().unwrap().clone();
                            if let Err(error) = aborted::<()>(signal).await {
                                cleaned.lock().push("execute".to_owned());
                                return Err(error);
                            }
                            empty_result()
                        }
                    }),
                    with_cancel(cancel(move |_args, api, _context| {
                        cancels.lock().push(seen(api.as_ref()));
                        async { Ok(()) }
                    })),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("ci"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = parked_task(&harness).await;
        signal(harness.as_ref(), id, "done", "x").await;
        running.promise.clone().await.unwrap();
        root.abort(&context(), None).await.unwrap();
        submission.wait(&context()).await.unwrap();
        assert_eq!(*cleaned.lock(), vec!["execute".to_owned()]);
        assert_eq!(*cancels.lock(), vec![run(None, Some(json!("first")))]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn does_not_run_for_a_parked_call_whose_tool_is_gone_the_abort_is_reported() {
        let setup = setup();
        let cancels: Runs = Arc::default();
        let installed = {
            let cancels = cancels.clone();
            add_tool(
                &setup.registry,
                signal_tool(
                    Arc::default(),
                    with_cancel(cancel(move |_args, api, _context| {
                        cancels.lock().push(run(api.wake(), None));
                        async { Ok(()) }
                    })),
                ),
                None,
            )
        };
        setup.faux.set_responses(vec![call("ci"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        parked_task(&harness).await;
        installed.dispose();
        root.abort(&context(), None).await.unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "unanswered");
        assert_eq!(*cancels.lock(), Vec::<Run>::new());
        assert!(
            reports(&setup).contains(
                &"Tool ci is not available: its parked call c1 was not cancelled".to_owned()
            ),
            "{:?}",
            reports(&setup)
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_in_the_run_itself_when_the_park_s_commit_finds_the_call_abort_marked() {
        let setup = setup();
        let release = deferred::<()>();
        let entered = deferred::<()>();
        let cancels: Runs = Arc::default();
        // What `cancel` saw of its context's abort signal: `Some(aborted)`, `None` without one.
        let signals: Arc<Mutex<Vec<Option<bool>>>> = Arc::default();
        {
            let (release, entered, cancels, signals) = (
                release.clone(),
                entered.clone(),
                cancels.clone(),
                signals.clone(),
            );
            add_tool(
                &setup.registry,
                tool(
                    "race",
                    execute(move |_args, _api, _context| {
                        let (release, entered) = (release.clone(), entered.clone());
                        async move {
                            entered.resolve(());
                            // The abort arrives while the tool still runs; it ignores the signal and parks anyway.
                            release.promise.clone().await?;
                            Ok(ToolReturn::park(sleep_on("k", Some(json!("started")))))
                        }
                    }),
                    with_cancel(cancel(move |_args, api, call_context| {
                        cancels.lock().push(seen(api.as_ref()));
                        signals
                            .lock()
                            .push(call_context.abort_signal().map(|signal| signal.aborted()));
                        async { Ok(()) }
                    })),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("race"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        entered.promise.clone().await.unwrap();
        let id = task_id_of(&slot_of(harness.as_ref()).await.expect("a slot")).expect("a task");
        let aborting = harness.abort_task(id, &context());
        wait_for(
            || {
                let harness = harness.clone();
                async move { task_json(harness.as_ref(), id).await["abortRequested"] == true }
                    .boxed()
            },
            None,
        )
        .await;
        release.resolve(());
        aborting.await.unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        // The run's cancel with the park's checkpoint; the abort handler finds `execute` without a wake and runs none.
        assert_eq!(*cancels.lock(), vec![run(None, Some(json!("started")))]);
        assert_eq!(*signals.lock(), vec![Some(false)]);
        root.abort(&context(), None).await.unwrap();
        submission.wait(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }
}

mod waking {
    use super::*;

    #[tokio::test]
    async fn ends_a_woken_call_whose_tool_is_gone_with_tool_unavailable_failed_and_reports_it() {
        let setup = setup();
        let runs: Runs = Arc::default();
        let installed = add_tool(
            &setup.registry,
            signal_tool(runs.clone(), Extra::default()),
            None,
        );
        setup.faux.set_responses(vec![call("ci"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = parked_task(&harness).await;
        installed.dispose();
        signal(harness.as_ref(), id, "done", "late").await;
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        let settled = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(to_js(&settled)["state"]["outcome"]["status"], "failed");
        let result = first_result(root.as_ref()).await;
        // Built from the slot: the details and diagnostics the parked run left stay.
        assert_match_object(
            &to_js(&result),
            &json!({ "isError": true, "details": { "build": 1 } }),
        );
        assert_contains(&text(Some(&result)), "[info] run 1");
        assert_contains(&text(Some(&result)), "Tool ci is not available");
        assert!(
            reports(&setup).contains(
                &"Tool ci is not available: its parked call c1 cannot run again".to_owned()
            ),
            "{:?}",
            reports(&setup)
        );
        assert_eq!(runs.lock().len(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_a_woken_unsafe_run_cut_off_by_a_crash_interrupted_after_cancel() {
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let cancels: Runs = Arc::default();
        let started = deferred::<()>();
        let runs = Arc::new(AtomicUsize::new(0));
        {
            let (cancels, started, runs) = (cancels.clone(), started.clone(), runs.clone());
            add_tool(
                &setup.registry,
                tool(
                    "ci",
                    execute(move |_args, api, call_context| {
                        let (started, runs) = (started.clone(), runs.clone());
                        async move {
                            runs.fetch_add(1, Ordering::SeqCst);
                            if api.wake().is_none() {
                                return Ok(ToolReturn::park(sleep_on(
                                    "done",
                                    Some(json!("first")),
                                )));
                            }
                            api.output(OutputChunk::Text("rerun\n"), None)?;
                            api.details(json!({ "woken": true }), &call_context).await?;
                            started.resolve(());
                            aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                            empty_result()
                        }
                    }),
                    with_cancel(cancel(move |_args, api, _context| {
                        cancels.lock().push(seen(api.as_ref()));
                        async { Ok(()) }
                    })),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("ci"), done()]);
        let crashed = open(&setup, sqlite(&path).await).await;
        let submission_id = crashed
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let id = parked_task(&crashed.harness).await;
        signal(crashed.harness.as_ref(), id, "done", "x").await;
        started.promise.clone().await.unwrap();
        // The process dies here: another one opens the same database.
        let next = open(&setup, sqlite(&path).await).await;
        assert_eq!(
            wait_submission(next.harness.as_ref(), submission_id).await,
            "done"
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(*cancels.lock(), vec![run(None, Some(json!("first")))]);
        let result = first_result(next.root.as_ref()).await;
        assert_contains(
            &text(Some(&result)),
            "Tool ci was interrupted and may have partially run",
        );
        next.harness.close(&context()).await.unwrap();
        crashed.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reruns_a_woken_safe_run_cut_off_by_a_crash_keeping_the_slot_s_details_and_diagnostics_not_its_output()
     {
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let started = deferred::<()>();
        let seen_runs: Runs = Arc::default();
        {
            let (started, seen_runs) = (started.clone(), seen_runs.clone());
            add_tool(
                &setup.registry,
                tool(
                    "ci",
                    execute(move |_args, api, call_context| {
                        let (started, seen_runs) = (started.clone(), seen_runs.clone());
                        async move {
                            let count = {
                                let mut seen_runs = seen_runs.lock();
                                seen_runs.push(seen(api.as_ref()));
                                seen_runs.len()
                            };
                            if api.wake().is_none() {
                                api.diagnostic(diagnostic("info", "parked"))?;
                                api.details(json!({ "build": 1 }), &call_context).await?;
                                return Ok(ToolReturn::park(sleep_on(
                                    "done",
                                    Some(json!("first")),
                                )));
                            }
                            if count == 2 {
                                api.output(OutputChunk::Text("cut off\n"), None)?;
                                started.resolve(());
                                aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                            }
                            empty_result()
                        }
                    }),
                    safe(),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("ci"), done()]);
        let crashed = open(&setup, sqlite(&path).await).await;
        let submission_id = crashed
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let id = parked_task(&crashed.harness).await;
        signal(crashed.harness.as_ref(), id, "done", "x").await;
        started.promise.clone().await.unwrap();
        let next = open(&setup, sqlite(&path).await).await;
        assert_eq!(
            wait_submission(next.harness.as_ref(), submission_id).await,
            "done"
        );
        let wake = signal_wake("done");
        assert_eq!(
            *seen_runs.lock(),
            vec![
                run(None, None),
                run(wake.clone(), Some(json!("first"))),
                run(wake, Some(json!("first"))),
            ]
        );
        // The park stored the details and diagnostics; the rerun starts from them, without the cut-off run's output.
        let result = first_result(next.root.as_ref()).await;
        assert_match_object(
            &to_js(&result),
            &json!({ "isError": false, "details": { "build": 1 } }),
        );
        assert_eq!(text(Some(&result)), "<harness>\n[info] parked\n</harness>");
        next.harness.close(&context()).await.unwrap();
        crashed.harness.close(&context()).await.unwrap();
    }
}

mod wrappers {
    use super::*;

    fn wrapper(wraps: Vec<pi_durable::harness::types::Wrap>) -> Arc<Extension> {
        let mut extension = Extension::new("wrapper");
        extension.wraps = Some(wraps);
        Arc::new(define_extension(extension))
    }

    #[tokio::test]
    async fn pass_a_base_s_park_through_and_a_park_of_their_own_is_invalid() {
        for own in [false, true] {
            let setup = setup();
            let runs: Runs = Arc::default();
            let base = signal_tool(runs.clone(), Extra::default());
            add_tool(&setup.registry, base.clone(), None);
            setup
                .registry
                .install(wrapper(vec![wrap_tool(
                    &base,
                    move |inner: ToolRegistration| {
                        let execute_inner = inner.execute.clone();
                        Ok(ToolRegistration {
                            execute: execute(move |args, api, call_context| {
                                let execute_inner = execute_inner.clone();
                                async move {
                                    let returned = execute_inner(args, api, call_context).await?;
                                    Ok(match returned {
                                        // `{ ...returned }`: an equal copy, another park object.
                                        ToolReturn::Park(park)
                                            if own && matches!(*park, ToolPark::Sleep { .. }) =>
                                        {
                                            ToolReturn::park((*park).clone())
                                        }
                                        returned => returned,
                                    })
                                }
                            }),
                            ..inner
                        })
                    },
                )]))
                .unwrap();
            setup.faux.set_responses(vec![call("ci"), done()]);
            let OpenedChat { harness, root } = open_memory(&setup).await;
            let submission = root.submit(input("go"), &context()).await.unwrap();
            if own {
                assert_eq!(wait_status(submission.as_ref()).await, "done");
                let result = first_result(root.as_ref()).await;
                assert_contains(
                    &text(Some(&result)),
                    "a wrapper returned a park its base did not return",
                );
            } else {
                let id = parked_task(&harness).await;
                signal(harness.as_ref(), id, "done", "wrapped").await;
                assert_eq!(wait_status(submission.as_ref()).await, "done");
                assert_eq!(runs.lock().len(), 2);
            }
            harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn accept_one_park_object_its_base_returns_to_calls_running_at_once() {
        let setup = setup();
        let shared = Arc::new(sleep_on("done", None));
        let base = tool(
            "ci",
            execute(move |_args, api, call_context| {
                let shared = shared.clone();
                async move {
                    if api
                        .read_signal(&DONE, "done", &call_context)
                        .await?
                        .is_none()
                    {
                        Ok(ToolReturn::Park(shared))
                    } else {
                        text_output("ok")
                    }
                }
            }),
            Extra::default(),
        );
        add_tool(&setup.registry, base.clone(), None);
        setup
            .registry
            .install(wrapper(vec![wrap_tool(
                &base,
                |inner: ToolRegistration| Ok(inner),
            )]))
            .unwrap();
        setup.faux.set_responses(vec![
            calls(vec![tool_call("ci", "a"), tool_call("ci", "b")]),
            done(),
        ]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let ids: Arc<Mutex<Vec<TaskId>>> = Arc::default();
        wait_for(
            || {
                let (harness, ids, root_id) = (harness.clone(), ids.clone(), root.id());
                async move {
                    let slots = live(harness.as_ref(), root_id)
                        .await
                        .and_then(|live| live.get("tools")?.as_array().cloned())
                        .unwrap_or_default();
                    let found: Vec<TaskId> = slots
                        .iter()
                        .filter(|slot| slot["status"] == "sleeping")
                        .filter_map(task_id_of)
                        .collect();
                    let count = found.len();
                    *ids.lock() = found;
                    count == 2
                }
                .boxed()
            },
            None,
        )
        .await;
        let ids = ids.lock().clone();
        for id in ids {
            signal(harness.as_ref(), id, "done", "x").await;
        }
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(
            results(&entries)
                .iter()
                .map(|result| result.is_error)
                .collect::<Vec<_>>(),
            vec![false, false]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn refuse_a_park_the_wrapper_kept_from_an_earlier_run_instead_of_asking_its_base() {
        let setup = setup();
        let base = signal_tool(Arc::default(), Extra::default());
        add_tool(&setup.registry, base.clone(), None);
        let kept: Arc<Mutex<Option<Arc<ToolPark>>>> = Arc::default();
        setup
            .registry
            .install(wrapper(vec![wrap_tool(
                &base,
                move |inner: ToolRegistration| {
                    let execute_inner = inner.execute.clone();
                    let kept = kept.clone();
                    Ok(ToolRegistration {
                        execute: execute(move |args, api, call_context| {
                            let (execute_inner, kept) = (execute_inner.clone(), kept.clone());
                            async move {
                                if let Some(park) = kept.lock().clone() {
                                    return Ok(ToolReturn::Park(park));
                                }
                                let returned = execute_inner(args, api, call_context).await?;
                                if let ToolReturn::Park(park) = &returned
                                    && matches!(**park, ToolPark::Sleep { .. })
                                {
                                    *kept.lock() = Some(park.clone());
                                }
                                Ok(returned)
                            }
                        }),
                        ..inner
                    })
                },
            )]))
            .unwrap();
        setup.faux.set_responses(vec![call("ci"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = parked_task(&harness).await;
        signal(harness.as_ref(), id, "done", "x").await;
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        let result = first_result(root.as_ref()).await;
        assert_contains(
            &text(Some(&result)),
            "a wrapper returned a park its base did not return",
        );
        harness.close(&context()).await.unwrap();
    }
}

/// Rust-only: parks whose checkpoint nests 100,000 levels deep, which upstream's park commit cannot copy
/// (`copyJson` in `tx.setTask` throws a RangeError). The expected values are what upstream stores at the pin, read
/// with a vitest script run against it: the commit's checks of the sleep or wait come before that copy, and a
/// cleanup `cancel` gets the checkpoint itself.
mod deep_checkpoints {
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

    /// What upstream stores for the call `c1` of tool `p` whose park is invalid with `why`: its tool task, failed,
    /// and its result entry, both without the ids and times a run varies.
    fn invalid_park_upstream(why: &str, entry_id: u64) -> (JsonValue, JsonValue) {
        let message = format!("Tool p returned an invalid park: {why}");
        (
            json!({
                "input": { "kind": "model", "assistant": 11, "callId": "c1" },
                "state": {
                    "status": "terminal",
                    "outcome": {
                        "status": "failed",
                        "error": { "message": "Tool p returned an invalid park" },
                        "result": { "kind": "model", "entryId": entry_id },
                    },
                },
            }),
            json!({
                "model": [{
                    "role": "toolResult",
                    "toolCallId": "c1",
                    "toolName": "p",
                    "content": [{ "type": "text", "text": format!("<harness>\n[error] {message}\n</harness>") }],
                    "isError": true,
                }],
                "data": { "diagnostics": [{ "severity": "error", "code": "invalid_park", "message": message }] },
                "kind": "pi.tool-result",
            }),
        )
    }

    /// The tool result entries of `root`, without the ids and times a run varies.
    async fn result_entries(root: &dyn pi_durable::harness::types::Conversation) -> Vec<JsonValue> {
        all_entries(root, None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .map(|entry| {
                let mut entry = to_js(entry);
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
            .collect()
    }

    /// The input and state of tool task `id`.
    async fn tool_task(harness: &dyn Harness, id: TaskId) -> JsonValue {
        let task = task_json(harness, id).await;
        json!({ "input": task["input"], "state": task["state"] })
    }

    /// A child task the tool may own and wait on: it sleeps on `Done` key `child`.
    fn child_task() -> JsonTask {
        let phases: IndexMap<String, JsonPhase> = [
            (
                "sleep".to_owned(),
                phase_to(|| NextTaskState::Sleeping {
                    checkpoint: json!({ "phase": "done" }),
                    until: None,
                    signals: Some(vec![DONE.key("child").unwrap()]),
                }),
            ),
            (
                "done".to_owned(),
                phase_to(|| completed(json!("child done"))),
            ),
        ]
        .into_iter()
        .collect();
        define_task(TaskDefinition {
            name: "test.child".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "sleep" }))),
            phases,
            abort: phase_to(|| aborted_with("test")),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task")
    }

    /// What a wrapper of tool `p` does with the park its base returns.
    #[derive(Clone, Copy)]
    enum Wrapper {
        /// Returns the base's park object itself.
        PassesOn,
        /// Returns `{ ...park }`: an equal copy, another park object.
        Copies,
    }

    /// Run one call of tool `p` with `execute` to the end of its submission and check that upstream ends it as an
    /// invalid park for `why`, with its result at `entry_id`.
    async fn ends_invalid(execute: ToolExecute, why: &str, entry_id: u64) {
        ends_invalid_through(None, execute, why, entry_id).await;
    }

    /// `ends_invalid` for a tool `p` that `wrapper`, when given, wraps.
    async fn ends_invalid_through(
        wrapper: Option<Wrapper>,
        base_execute: ToolExecute,
        why: &str,
        entry_id: u64,
    ) {
        let setup = setup();
        add_task(&setup.registry, AnyTask::new(child_task()), None);
        let base = tool("p", base_execute, Extra::default());
        add_tool(&setup.registry, base.clone(), None);
        if let Some(wrapper) = wrapper {
            let wrap = wrap_tool(&base, move |inner: ToolRegistration| {
                let execute_inner = inner.execute.clone();
                Ok(ToolRegistration {
                    execute: execute(move |args, api, call_context| {
                        let execute_inner = execute_inner.clone();
                        async move {
                            let returned = execute_inner(args, api, call_context).await?;
                            Ok(match (wrapper, returned) {
                                (Wrapper::Copies, ToolReturn::Park(park)) => {
                                    ToolReturn::park((*park).clone())
                                }
                                (_, returned) => returned,
                            })
                        }
                    }),
                    ..inner
                })
            });
            let mut extension = Extension::new("wrapper");
            extension.wraps = Some(vec![wrap]);
            setup
                .registry
                .install(Arc::new(define_extension(extension)))
                .unwrap();
        }
        setup.faux.set_responses(vec![call("p"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        let (task, result) = invalid_park_upstream(why, entry_id);
        assert_eq!(result_entries(root.as_ref()).await, vec![result]);
        assert_eq!(tool_task(harness.as_ref(), TaskId(12)).await, task);
        assert_eq!(reports(&setup), Vec::<String>::new());
        harness.close(&context()).await.unwrap();
    }

    fn parks(park: impl Fn() -> ToolPark + Send + Sync + 'static) -> ToolExecute {
        let park = Arc::new(park);
        execute(move |_args, _api, _context| {
            let park = park.clone();
            async move { Ok(ToolReturn::park(park())) }
        })
    }

    #[tokio::test]
    async fn a_sleep_until_minus_1_says_it_is_not_a_time() {
        let sleep = parks(|| ToolPark::Sleep {
            checkpoint: Some(deep().into()),
            until: Some(-1.0),
            signals: None,
        });
        ends_invalid(
            sleep,
            "Task 12 cannot sleep until -1: not a time in milliseconds",
            13,
        )
        .await;
    }

    #[tokio::test]
    async fn a_sleep_without_until_or_signals_says_so() {
        let sleep = parks(|| ToolPark::Sleep {
            checkpoint: Some(deep().into()),
            until: None,
            signals: None,
        });
        ends_invalid(sleep, "Task 12 cannot sleep without until or signals", 13).await;
    }

    #[tokio::test]
    async fn a_valid_sleep_fails_its_commit_with_the_range_error() {
        let sleep = parks(|| ToolPark::Sleep {
            checkpoint: Some(deep().into()),
            until: Some(1e15),
            signals: None,
        });
        ends_invalid(sleep, "Maximum call stack size exceeded", 13).await;
    }

    #[tokio::test]
    async fn a_wait_on_its_own_task_says_the_task_is_not_owned_by_the_call() {
        // The only way a tool's wait could close a cycle; the park refuses it before the commit.
        let wait = execute(|_args, api, _context| async move {
            Ok(ToolReturn::park(ToolPark::Wait {
                checkpoint: Some(deep().into()),
                on: vec![api.task_id()],
                policy: JoinPolicy::Any,
            }))
        });
        ends_invalid(wait, "task 12 is not owned by the call", 13).await;
    }

    #[tokio::test]
    async fn a_valid_wait_on_a_child_it_owns_fails_its_commit_with_the_range_error() {
        let child = child_task();
        let wait = execute(move |_args, api, call_context| {
            let child = child.clone();
            async move {
                let id = api
                    .create_task(
                        &child,
                        JsonValue::Null,
                        ToolTaskOptions {
                            task: TaskOptions::new(TaskOwnership::Task {
                                task_id: api.task_id(),
                            }),
                            key: None,
                        },
                        &call_context,
                    )
                    .await?;
                Ok(ToolReturn::park(ToolPark::Wait {
                    checkpoint: Some(deep().into()),
                    on: vec![id],
                    policy: JoinPolicy::Any,
                }))
            }
        });
        ends_invalid(wait, "Maximum call stack size exceeded", 14).await;
    }

    /// Parks the base of a wrapper returns: the wrapper's park passes the composite check by identity, so each ends
    /// as the base's own park does upstream, and one the wrapper copied is refused as a park of its own.
    mod through_a_wrapper {
        use super::*;

        #[tokio::test]
        async fn a_sleep_until_minus_1_says_it_is_not_a_time() {
            let sleep = parks(|| ToolPark::Sleep {
                checkpoint: Some(deep().into()),
                until: Some(-1.0),
                signals: None,
            });
            ends_invalid_through(
                Some(Wrapper::PassesOn),
                sleep,
                "Task 12 cannot sleep until -1: not a time in milliseconds",
                13,
            )
            .await;
        }

        #[tokio::test]
        async fn a_valid_sleep_fails_its_commit_with_the_range_error() {
            let sleep = parks(|| ToolPark::Sleep {
                checkpoint: Some(deep().into()),
                until: Some(1e15),
                signals: None,
            });
            ends_invalid_through(
                Some(Wrapper::PassesOn),
                sleep,
                "Maximum call stack size exceeded",
                13,
            )
            .await;
        }

        #[tokio::test]
        async fn a_wait_on_its_own_task_says_the_task_is_not_owned_by_the_call() {
            let wait = execute(|_args, api, _context| async move {
                Ok(ToolReturn::park(ToolPark::Wait {
                    checkpoint: Some(deep().into()),
                    on: vec![api.task_id()],
                    policy: JoinPolicy::Any,
                }))
            });
            ends_invalid_through(
                Some(Wrapper::PassesOn),
                wait,
                "task 12 is not owned by the call",
                13,
            )
            .await;
        }

        #[tokio::test]
        async fn a_valid_wait_on_a_child_it_owns_fails_its_commit_with_the_range_error() {
            let child = child_task();
            let wait = execute(move |_args, api, call_context| {
                let child = child.clone();
                async move {
                    let id = api
                        .create_task(
                            &child,
                            JsonValue::Null,
                            ToolTaskOptions {
                                task: TaskOptions::new(TaskOwnership::Task {
                                    task_id: api.task_id(),
                                }),
                                key: None,
                            },
                            &call_context,
                        )
                        .await?;
                    Ok(ToolReturn::park(ToolPark::Wait {
                        checkpoint: Some(deep().into()),
                        on: vec![id],
                        policy: JoinPolicy::Any,
                    }))
                }
            });
            ends_invalid_through(
                Some(Wrapper::PassesOn),
                wait,
                "Maximum call stack size exceeded",
                14,
            )
            .await;
        }

        #[tokio::test]
        async fn a_copy_of_the_base_s_park_is_a_park_its_base_did_not_return() {
            let sleep = parks(|| ToolPark::Sleep {
                checkpoint: Some(deep().into()),
                until: Some(1e15),
                signals: None,
            });
            ends_invalid_through(
                Some(Wrapper::Copies),
                sleep,
                "a wrapper returned a park its base did not return",
                13,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn a_park_whose_commit_finds_the_call_abort_marked_cleans_up_with_the_checkpoint() {
        let setup = setup();
        let release = deferred::<()>();
        let entered = deferred::<()>();
        // The wake and the depth of the checkpoint of each `cancel`.
        type Cancels = Arc<Mutex<Vec<(Option<WakeReason>, Option<usize>)>>>;
        let cancels: Cancels = Arc::default();
        {
            let (release, entered, cancels) = (release.clone(), entered.clone(), cancels.clone());
            add_tool(
                &setup.registry,
                tool(
                    "race",
                    execute(move |_args, _api, _context| {
                        let (release, entered) = (release.clone(), entered.clone());
                        async move {
                            entered.resolve(());
                            release.promise.clone().await?;
                            Ok(ToolReturn::park(sleep_on("k", Some(deep()))))
                        }
                    }),
                    with_cancel(cancel(move |_args, api, _context| {
                        let checkpoint = api.checkpoint();
                        let depth = checkpoint.as_ref().map(pi_js::depth::depth_of);
                        if let Some(checkpoint) = checkpoint {
                            pi_js::drop_deep(checkpoint);
                        }
                        cancels.lock().push((api.wake(), depth));
                        async { Ok(()) }
                    })),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call("race"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the root's abort after the awaited
        // `waitForTask()` comes before the generation goes on to its next turn.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let submission = root.submit(input("go"), &context()).await.unwrap();
                entered.promise.clone().await.unwrap();
                let id = task_id_of(&slot_of(harness.as_ref()).await.expect("a slot")).expect("a task");
                let aborting = harness.abort_task(id, &context());
                wait_for(
                    || {
                        let harness = harness.clone();
                        async move { task_json(harness.as_ref(), id).await["abortRequested"] == true }
                            .boxed()
                    },
                    None,
                )
                .await;
                release.resolve(());
                aborting.await.unwrap();
                harness.wait_for_task(id, &context()).await.unwrap();
                assert_eq!(*cancels.lock(), vec![(None, Some(DEPTH))]);
                root.abort(&context(), None).await.unwrap();
                assert_eq!(wait_status(submission.as_ref()).await, "unanswered");
                assert_eq!(
                    result_entries(root.as_ref()).await,
                    vec![json!({
                        "model": [{
                            "role": "toolResult",
                            "toolCallId": "c1",
                            "toolName": "race",
                            "content": [{ "type": "text", "text": "<harness>\n[error] Tool race was aborted\n</harness>" }],
                            "isError": true,
                        }],
                        "data": { "diagnostics": [{ "severity": "error", "code": "aborted", "message": "Tool race was aborted" }] },
                        "kind": "pi.tool-result",
                    })]
                );
                assert_eq!(
                    tool_task(harness.as_ref(), id).await,
                    json!({
                        "input": { "kind": "model", "assistant": 11, "callId": "c1" },
                        "state": {
                            "status": "terminal",
                            "outcome": { "status": "aborted", "result": { "kind": "model", "entryId": 13 } },
                        },
                    })
                );
                assert_eq!(reports(&setup), Vec::<String>::new());
                harness.close(&context()).await.unwrap();
            })
            .await;
    }
}
