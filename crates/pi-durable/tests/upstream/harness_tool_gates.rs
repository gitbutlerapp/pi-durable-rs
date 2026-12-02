//! Port of packages/durable/test/harness-tool-gates.test.ts at upstream 0b251093e.
//!
//! Gates before a tool runs (spec suspendable §5): `beforeTool` sleeps, the `call` phase asked again on every wake,
//! registry changes and opens that wake parked calls, and the deadline path of such a wake.
//!
//! Deviations from upstream:
//! - Counters are atomics shared with the tools and hooks that count.
//! - Task states are compared as their JSON with numbers written as JavaScript writes them ([`js`]).
//! - Waits on Harness progress (`waitFor`) poll in real time (`wait_for`), since the Harness core runs on its own
//!   runtime.
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{Message, StopReason, TextContent, TextOrImageContent, ToolResultMessage};
use pi_durable::entries::TOOL_RESULT_ENTRY;
use pi_durable::harness::define::{define_extension, define_tool, hook};
use pi_durable::harness::live::{LIVE_DOC, LiveState, SlotStatus};
use pi_durable::harness::tool::TOOL_TASK;
use pi_durable::harness::types::{
    BeforeToolDecision, Extension, GateSleep, Harness, HookRegistration, SubmissionDraft,
    ToolExecutionResult, ToolHooks, ToolPark, ToolRegistration, ToolReturn,
};
use pi_durable::signals::{
    SignalDefinition, SignalResult, SignalState, SignalToken, define_signal,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::types::{ConversationId, DocArgs, EntryRecord, Storage, TaskId};
use pi_schema::builders::{bool, obj, str};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::add_tool;
use crate::session_support::{assert_match_object, context};
use crate::task_support::deferred;

static APPROVAL: LazyLock<SignalToken> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "test.approval".to_owned(),
        version: 1,
        schema: obj([("allow", bool().into())]).typed::<JsonValue>(),
        migrate: None,
    })
    .expect("a valid signal")
});

const DAY: f64 = 24.0 * 60.0 * 60.0 * 1000.0;

/// `value` with its numbers as JavaScript writes them, so `1000.0` equals `1000`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(value)).unwrap()
}

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-gates-")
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

fn call(command: &str) -> FauxResponseStep {
    let JsonValue::Object(args) = json!({ "command": command }) else {
        unreachable!()
    };
    faux_assistant_message(
        faux_tool_call(
            "bash",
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

fn default_call() -> FauxResponseStep {
    call("rm -rf build")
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

fn registration(name: &str, execute: pi_durable::harness::types::ToolExecute) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: obj([("command", str().into())]).into_value(),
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
    })
}

/// A `bash` stand-in that counts its runs.
fn bash_tool(runs: Arc<AtomicUsize>) -> ToolRegistration {
    registration(
        "bash",
        Arc::new(move |args, _api, _context| {
            let runs = runs.clone();
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                let command = args["command"].as_str().unwrap_or("").to_owned();
                Ok(ToolReturn::Result(ToolExecutionResult {
                    output: Some(
                        vec![TextOrImageContent::Text(TextContent::new(format!(
                            "ran {command}"
                        )))]
                        .into(),
                    ),
                    ..ToolExecutionResult::default()
                }))
            }
            .boxed()
        }),
    )
}

fn block(reason: &str) -> Option<BeforeToolDecision> {
    Some(BeforeToolDecision {
        block: Some(reason.to_owned()),
        ..BeforeToolDecision::default()
    })
}

fn sleep_on(
    signals: Vec<pi_durable::signals::SignalKey>,
    until: Option<f64>,
) -> Option<BeforeToolDecision> {
    Some(BeforeToolDecision {
        sleep: Some(GateSleep {
            until,
            signals: Some(signals),
        }),
        ..BeforeToolDecision::default()
    })
}

/// The approval gate of spec §5.1: sleeps on an approval keyed by the command, with a deadline fixed at its first pass.
fn approvals(passes: Arc<AtomicUsize>) -> HookRegistration {
    hook(
        &TOOL_TASK,
        ToolHooks {
            before_tool: Some(Arc::new(move |gated, api, call_context| {
                let passes = passes.clone();
                async move {
                    passes.fetch_add(1, Ordering::SeqCst);
                    let arguments = gated.call.arguments.to_value();
                    let key = arguments["command"]
                        .as_str()
                        .unwrap_or("")
                        .replace(' ', "_");
                    let state = api.read_signal(&APPROVAL, &key, &call_context).await?;
                    let until = api
                        .memo_or(
                            &format!("approvals.until.{key}"),
                            json!(api.now()? + DAY),
                            &call_context,
                        )
                        .await?;
                    Ok(match state {
                        None => sleep_on(vec![APPROVAL.key(&key).unwrap()], until.as_f64()),
                        Some(SignalState::Expired) => block("No approval within a day"),
                        Some(SignalState::Value { value }) => {
                            if value["allow"] == json!(true) {
                                None
                            } else {
                                block("Not approved")
                            }
                        }
                    })
                }
                .boxed()
            })),
            after_tool: None,
        },
    )
}

fn extension(name: &str, hooks: Vec<HookRegistration>) -> Arc<Extension> {
    let mut extension = Extension::new(name);
    if !hooks.is_empty() {
        extension.hooks = Some(hooks);
    }
    Arc::new(define_extension(extension))
}

fn setup() -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions::default())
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

async fn live(harness: &dyn Harness) -> Option<LiveState> {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(ConversationId(1)),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| serde_json::from_value(value.to_value()).expect("pi.live reads as LiveState"))
}

/// The task of the root's first tool slot, once it sleeps at its gates.
async fn gated(harness: &Arc<dyn Harness>) -> TaskId {
    let id: Arc<Mutex<Option<TaskId>>> = Arc::default();
    wait_for(
        || {
            let (harness, id) = (harness.clone(), id.clone());
            async move {
                let slot = live(harness.as_ref())
                    .await
                    .and_then(|live| live.tools)
                    .and_then(|tools| tools.into_iter().next());
                let found = slot.as_ref().and_then(|slot| slot.task_id);
                *id.lock() = found;
                found.is_some()
                    && slot.is_some_and(|slot| slot.progress.status == SlotStatus::Sleeping)
            }
            .boxed()
        },
        None,
    )
    .await;
    id.lock().expect("a tool task")
}

async fn task_state(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let task = harness.get_task(id, &context()).await.unwrap();
    js(&serde_json::to_value(task).unwrap()["state"])
}

fn key_json(key: &str) -> JsonValue {
    serde_json::to_value(APPROVAL.key(key).unwrap()).unwrap()
}

async fn wait_status(submission: &dyn pi_durable::harness::types::Submission) -> String {
    submission
        .wait(&context())
        .await
        .unwrap()
        .status
        .as_str()
        .to_owned()
}

async fn wait_submission(harness: &dyn Harness, id: pi_durable::types::SubmissionId) -> String {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission");
    wait_status(submission.as_ref()).await
}

fn count(counter: &AtomicUsize) -> usize {
    counter.load(Ordering::SeqCst)
}

mod a_beforetool_sleep {
    use super::*;

    #[tokio::test]
    async fn parks_the_call_before_it_runs_and_runs_it_once_approved() {
        let setup = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        let passes = Arc::new(AtomicUsize::new(0));
        add_tool(&setup.registry, bash_tool(runs.clone()), None);
        setup
            .registry
            .install(extension("approvals", vec![approvals(passes.clone())]))
            .unwrap();
        setup.faux.set_responses(vec![default_call(), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = gated(&harness).await;
        assert_match_object(
            &task_state(harness.as_ref(), id).await,
            &json!({
                "status": "sleeping",
                "checkpoint": { "phase": "call" },
                "signals": [key_json("rm_-rf_build")],
            }),
        );
        wait_for(|| !harness.wake().active, None).await;
        assert_eq!(count(&runs), 0);
        harness
            .signal(
                id,
                &APPROVAL,
                "rm_-rf_build",
                json!({ "allow": true }),
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(count(&runs), 1);
        assert_eq!(count(&passes), 2);
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(text(results(&entries).first()), "ran rm -rf build");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn blocks_on_a_denial_and_on_the_deadline_after_which_a_late_answer_is_closed() {
        for outcome in ["denied", "expired"] {
            let setup = setup();
            let offset = Arc::new(Mutex::new(0.0));
            {
                let offset = offset.clone();
                setup.set_now(move || date_now() + *offset.lock());
            }
            let runs = Arc::new(AtomicUsize::new(0));
            add_tool(&setup.registry, bash_tool(runs.clone()), None);
            setup
                .registry
                .install(extension(
                    "approvals",
                    vec![approvals(Arc::new(AtomicUsize::new(0)))],
                ))
                .unwrap();
            setup.faux.set_responses(vec![default_call(), done()]);
            let OpenedChat { harness, root } = open_memory(&setup).await;
            let submission = root.submit(input("go"), &context()).await.unwrap();
            let id = gated(&harness).await;
            if outcome == "denied" {
                harness
                    .signal(
                        id,
                        &APPROVAL,
                        "rm_-rf_build",
                        json!({ "allow": false }),
                        &context(),
                    )
                    .await
                    .unwrap();
            } else {
                *offset.lock() = DAY;
                harness.resume().unwrap();
            }
            assert_eq!(wait_status(submission.as_ref()).await, "done");
            assert_eq!(count(&runs), 0);
            let entries = all_entries(root.as_ref(), None).await.unwrap();
            let expected = if outcome == "denied" {
                "Not approved"
            } else {
                "No approval within a day"
            };
            let found = text(results(&entries).first());
            assert!(found.contains(expected), "{found}");
            if outcome == "expired" {
                assert_eq!(
                    harness
                        .signal(
                            id,
                            &APPROVAL,
                            "rm_-rf_build",
                            json!({ "allow": true }),
                            &context()
                        )
                        .await
                        .unwrap(),
                    SignalResult::Closed
                );
            }
            harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn asks_every_gate_again_on_each_wake_in_extension_order_and_stops_at_the_first_that_sleeps()
     {
        let setup = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        let passes = Arc::new(AtomicUsize::new(0));
        let quiet = Arc::new(AtomicUsize::new(0));
        add_tool(&setup.registry, bash_tool(runs.clone()), None);
        setup
            .registry
            .install(extension("approvals", vec![approvals(passes.clone())]))
            .unwrap();
        {
            let quiet = quiet.clone();
            setup
                .registry
                .install(extension(
                    "quiet-hours",
                    vec![hook(
                        &TOOL_TASK,
                        ToolHooks {
                            before_tool: Some(Arc::new(move |_call, _api, _context| {
                                quiet.fetch_add(1, Ordering::SeqCst);
                                async { Ok(None) }.boxed()
                            })),
                            after_tool: None,
                        },
                    )],
                ))
                .unwrap();
        }
        setup.faux.set_responses(vec![default_call(), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let id = gated(&harness).await;
        assert_eq!([count(&passes), count(&quiet)], [1, 0]);
        harness
            .signal(
                id,
                &APPROVAL,
                "rm_-rf_build",
                json!({ "allow": true }),
                &context(),
            )
            .await
            .unwrap();
        submission.wait(&context()).await.unwrap();
        assert_eq!([count(&passes), count(&quiet), count(&runs)], [2, 1, 1]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_call_invalid_park_when_the_sleep_waits_for_nothing() {
        let setup = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        add_tool(&setup.registry, bash_tool(runs.clone()), None);
        setup
            .registry
            .install(extension(
                "bad",
                vec![hook(
                    &TOOL_TASK,
                    ToolHooks {
                        before_tool: Some(Arc::new(|_call, _api, _context| {
                            async {
                                Ok(Some(BeforeToolDecision {
                                    sleep: Some(GateSleep::default()),
                                    ..BeforeToolDecision::default()
                                }))
                            }
                            .boxed()
                        })),
                        after_tool: None,
                    },
                )],
            ))
            .unwrap();
        setup.faux.set_responses(vec![default_call(), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(count(&runs), 0);
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let found = text(results(&entries).first());
        assert!(found.contains("cannot wait at its gates"), "{found}");
        harness.close(&context()).await.unwrap();
    }
}

mod registry_changes_and_opens {
    use super::*;

    #[tokio::test]
    async fn wake_a_call_parked_at_its_gates_so_the_gates_installed_then_decide() {
        let setup = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        let passes = Arc::new(AtomicUsize::new(0));
        add_tool(&setup.registry, bash_tool(runs.clone()), None);
        let gate = extension("approvals", vec![approvals(passes.clone())]);
        setup.registry.install(gate.clone()).unwrap();
        setup.faux.set_responses(vec![default_call(), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        gated(&harness).await;
        // Another extension installed: asked again, and still asleep.
        setup
            .registry
            .install(extension("other", Vec::new()))
            .unwrap();
        wait_for(|| count(&passes) == 2, None).await;
        // The gate uninstalled: the next pass runs the call.
        setup.registry.uninstall(&gate);
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!([count(&passes), count(&runs)], [2, 1]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn wake_a_sleep_committed_under_a_snapshot_a_publication_replaced_while_the_gate_ran() {
        let setup = setup();
        let passes = Arc::new(AtomicUsize::new(0));
        let entered = deferred::<()>();
        let release = deferred::<()>();
        add_tool(
            &setup.registry,
            bash_tool(Arc::new(AtomicUsize::new(0))),
            None,
        );
        {
            let (passes, entered, release) = (passes.clone(), entered.clone(), release.clone());
            setup
                .registry
                .install(extension(
                    "slow",
                    vec![hook(
                        &TOOL_TASK,
                        ToolHooks {
                            before_tool: Some(Arc::new(move |_call, _api, _context| {
                                let (passes, entered, release) =
                                    (passes.clone(), entered.clone(), release.clone());
                                async move {
                                    let pass = passes.fetch_add(1, Ordering::SeqCst) + 1;
                                    if pass == 1 {
                                        entered.resolve(());
                                        release.promise.clone().await?;
                                    }
                                    let pass = passes.load(Ordering::SeqCst);
                                    Ok(if pass < 3 {
                                        sleep_on(
                                            vec![APPROVAL.key(&format!("k{pass}")).unwrap()],
                                            None,
                                        )
                                    } else {
                                        None
                                    })
                                }
                                .boxed()
                            })),
                            after_tool: None,
                        },
                    )],
                ))
                .unwrap();
        }
        setup.faux.set_responses(vec![default_call(), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        entered.promise.clone().await.unwrap();
        setup
            .registry
            .install(extension("other", Vec::new()))
            .unwrap();
        release.resolve(());
        // The first sleep is woken at once; the second one waits for its key.
        let id = gated(&harness).await;
        wait_for(|| count(&passes) == 2, None).await;
        harness
            .signal(id, &APPROVAL, "k2", json!({ "allow": true }), &context())
            .await
            .unwrap();
        assert_eq!(wait_status(submission.as_ref()).await, "done");
        assert_eq!(count(&passes), 3);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn wake_a_call_parked_at_its_gates_at_open_before_its_deadline_so_a_gate_removed_meanwhile_lets_it_run()
     {
        let (_directory, path) = sqlite_path();
        let passes = Arc::new(AtomicUsize::new(0));
        let runs = Arc::new(AtomicUsize::new(0));
        let build = |with_gate: bool| {
            let setup = setup();
            add_tool(&setup.registry, bash_tool(runs.clone()), None);
            if with_gate {
                setup
                    .registry
                    .install(extension("approvals", vec![approvals(passes.clone())]))
                    .unwrap();
            }
            setup.faux.set_responses(vec![default_call(), done()]);
            setup
        };
        let first = build(true);
        let opened = open(&first, sqlite(&path).await).await;
        let submission_id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        gated(&opened.harness).await;
        opened.harness.close(&context()).await.unwrap();
        // The next process installs no approvals: the call runs at open, no signal, no deadline.
        let setup = build(false);
        setup.faux.set_responses(vec![done()]);
        let opened = open(&setup, sqlite(&path).await).await;
        assert_eq!(
            wait_submission(opened.harness.as_ref(), submission_id).await,
            "done"
        );
        assert_eq!([count(&passes), count(&runs)], [1, 1]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leave_a_call_parked_in_execute_alone() {
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        {
            let runs = runs.clone();
            add_tool(
                &setup.registry,
                registration(
                    "bash",
                    Arc::new(move |_args, api, _context| {
                        runs.fetch_add(1, Ordering::SeqCst);
                        let returned = if api.wake().is_none() {
                            ToolReturn::park(ToolPark::Sleep {
                                checkpoint: None,
                                until: None,
                                signals: Some(vec![APPROVAL.key("done").unwrap()]),
                            })
                        } else {
                            ToolReturn::Result(ToolExecutionResult {
                                output: Some(Vec::new().into()),
                                ..ToolExecutionResult::default()
                            })
                        };
                        async move { Ok(returned) }.boxed()
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![default_call(), done()]);
        let opened = open(&setup, sqlite(&path).await).await;
        opened.root.submit(input("go"), &context()).await.unwrap();
        let id = gated(&opened.harness).await;
        setup
            .registry
            .install(extension("other", Vec::new()))
            .unwrap();
        opened.harness.close(&context()).await.unwrap();
        let opened = open(&setup, sqlite(&path).await).await;
        wait_for(|| !opened.harness.wake().active, None).await;
        assert_match_object(
            &task_state(opened.harness.as_ref(), id).await,
            &json!({ "status": "sleeping", "checkpoint": { "phase": "parked" } }),
        );
        assert_eq!(count(&runs), 1);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn take_the_deadline_path_for_a_gate_whose_deadline_passed_so_its_keys_expire() {
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let offset = Arc::new(Mutex::new(0.0));
        {
            let offset = offset.clone();
            setup.set_now(move || date_now() + *offset.lock());
        }
        let passes = Arc::new(AtomicUsize::new(0));
        let runs = Arc::new(AtomicUsize::new(0));
        add_tool(&setup.registry, bash_tool(runs.clone()), None);
        setup
            .registry
            .install(extension("approvals", vec![approvals(passes.clone())]))
            .unwrap();
        setup.faux.set_responses(vec![default_call(), done()]);
        let opened = open_chat(sqlite(&path).await, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        let submission_id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let id = gated(&opened.harness).await;
        opened.harness.close(&context()).await.unwrap();
        // Reopened after the deadline: the open's wake expires the key, and the gate blocks.
        *offset.lock() = 2.0 * DAY;
        let opened = open(&setup, sqlite(&path).await).await;
        assert_eq!(
            wait_submission(opened.harness.as_ref(), submission_id).await,
            "done"
        );
        assert_eq!(count(&passes), 2);
        assert_eq!(count(&runs), 0);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let found = text(results(&entries).first());
        assert!(found.contains("No approval within a day"), "{found}");
        assert_eq!(
            opened
                .harness
                .signal(
                    id,
                    &APPROVAL,
                    "rm_-rf_build",
                    json!({ "allow": true }),
                    &context()
                )
                .await
                .unwrap(),
            SignalResult::Closed
        );
        opened.harness.close(&context()).await.unwrap();
    }
}
