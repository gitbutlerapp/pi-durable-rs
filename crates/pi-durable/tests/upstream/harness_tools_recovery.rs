//! Port of packages/durable/test/harness-tools-recovery.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - Documents, task states, and checkpoints are compared as JSON with numbers written as JavaScript writes them
//!   ([`js`]).
//! - The faulted tool's result holds details nested deeper than `pi_js::depth::MAX_DEPTH`, since a Rust value cannot
//!   hold a function: the result commit then throws `copyJson()`'s RangeError, where upstream's throws its non-JSON
//!   function error, and the scheduler faults the task the same way.
//! - `{ ...registration, replay }` is a clone of the registration with `replay` set.
//! - "answers an unsafe tool interrupted after intent with its durable partial output" resumes the reopened Harness and
//!   reads the task through `Harness::run_on_core`, as upstream's run on the Harness's event loop: a caller off the core
//!   is only resumed before the core's next step (PORTING.md, "Runtime").

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{Message, StopReason, TextOrImageContent, ToolResultMessage};
use pi_durable::entries::TOOL_RESULT_ENTRY;
use pi_durable::env::ExecutionEnv;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::tool::TOOL_TASK;
use pi_durable::harness::types::{
    AbortTaskResult, AgentChange, EnvBuilder, ExtensionsChange, GenerationHooks, Harness,
    PartialProgressPolicy, SubmissionDraft, ToolExecute, ToolExecutionResult, ToolHooks,
    ToolRegistration, ToolReplay, ToolReturn,
};
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tools::bash::create_bash_tool;
use pi_durable::types::{
    ConversationId, DocArgs, EntryRecord, ROOT_CONVERSATION_ID, Session, Storage, TaskId, TaskQuery,
};
use pi_schema::builders::{Property, obj};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatEnv, ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::session_support::{assert_match_object, context};
use crate::task_support::{Deferred, aborted, deferred};

/// `value` with its numbers as JavaScript writes them, so `1000.0` equals `1000`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(value)).unwrap()
}

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-tools-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

async fn storage(path: &Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .expect("the storage opens"),
    )
}

async fn open(path: &Path, setup: &ChatSetup, env: Option<Arc<dyn ExecutionEnv>>) -> OpenedChat {
    let opened = open_chat(
        storage(path).await,
        setup,
        OpenChatOptions {
            env: env.map(ChatEnv::Env),
        },
    )
    .await
    .unwrap();
    opened.harness.resume().unwrap();
    opened
}

fn tool(name: &str, execute: ToolExecute, replay: Option<ToolReplay>) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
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

fn empty() -> ToolReturn {
    ToolReturn::Result(ToolExecutionResult::default())
}

fn call(name: &str, id: Option<&str>) -> FauxResponseStep {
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
    .into()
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
                other => panic!("a tool result, got {other:?}"),
            },
        )
        .collect()
}

fn text(message: Option<&ToolResultMessage>) -> String {
    message
        .map(|message| message.content.as_slice())
        .unwrap_or_default()
        .iter()
        .map(|item| match item {
            TextOrImageContent::Text(text) => text.text.to_string(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn js_of<T: serde::Serialize>(value: &T) -> JsonValue {
    js(&serde_json::to_value(value).unwrap())
}

async fn live(harness: &dyn Harness, id: ConversationId) -> Option<JsonValue> {
    harness
        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
        .await
        .unwrap()
        .map(|value| js(&value.to_value()))
}

async fn tool_task_id(harness: &dyn Harness) -> TaskId {
    let id: Arc<Mutex<Option<TaskId>>> = Arc::default();
    let found = id.clone();
    wait_for(
        move || {
            let snapshot = harness.snapshot(
                &LIVE_DOC.erased(),
                DocArgs::owned(ROOT_CONVERSATION_ID),
                &context(),
            );
            let found = found.clone();
            async move {
                let live = snapshot.await.unwrap().map(|value| value.to_value());
                let task_id = live
                    .as_ref()
                    .and_then(|live| live["tools"].get(0))
                    .and_then(|slot| slot.get("taskId"))
                    .map(|id| serde_json::from_value::<TaskId>(id.clone()).unwrap());
                *found.lock() = task_id;
                task_id.is_some()
            }
            .boxed()
        },
        None,
    )
    .await;
    id.lock().expect("a tool task")
}

async fn task_state(harness: &dyn Harness, id: TaskId) -> JsonValue {
    let record = harness
        .get_task(id, &context())
        .await
        .unwrap()
        .expect("the task");
    js_of(&record)["state"].clone()
}

async fn settle(harness: &dyn Harness, id: pi_durable::types::SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("the submission");
    js_of(&submission.wait(&context()).await.unwrap())
}

/// A tool that writes output, then blocks until its invocation is cancelled the first `blocking` times it runs.
/// `started` resolves once the output is committed; a close stores it.
struct BlockingTool {
    registration: ToolRegistration,
    started: Deferred,
    runs: Arc<AtomicUsize>,
}

fn blocking_tool(name: &str, replay: Option<ToolReplay>) -> BlockingTool {
    let started = deferred::<()>();
    let runs = Arc::new(AtomicUsize::new(0));
    let blocking = 1;
    let (counted, reached) = (runs.clone(), started.clone());
    let registration = tool(
        name,
        Arc::new(move |_args, api, call_context| {
            let run = counted.fetch_add(1, Ordering::SeqCst) + 1;
            let reached = reached.clone();
            async move {
                api.output(
                    pi_durable::harness::types::OutputChunk::Text(&format!("run {run}\n")),
                    None,
                )?;
                api.details(json!({ "run": run }), &call_context).await?;
                if run <= blocking {
                    reached.resolve(());
                    aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                }
                Ok(empty())
            }
            .boxed()
        }),
        replay,
    );
    BlockingTool {
        registration,
        started,
        runs,
    }
}

mod tool_recovery {
    use super::*;

    #[tokio::test]
    async fn answers_an_unsafe_tool_interrupted_after_intent_with_its_durable_partial_output() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let BlockingTool {
            registration,
            started,
            runs,
        } = blocking_tool("work", None);
        add_tool(&setup.registry, registration, None);
        setup.faux.set_responses(vec![call("work", None), done()]);
        let opened = open(&path, &setup, None).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.clone().await.unwrap();
        let task_id = tool_task_id(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();

        // The reopen's resume and the read run on the Harness's core, as upstream's run on its event loop: the task is
        // read before the scheduler's recovery goes on.
        let opened = open_chat(storage(&path).await, &setup, OpenChatOptions { env: None })
            .await
            .unwrap();
        let on_core = opened.harness.clone();
        let state = opened
            .harness
            .run_on_core(move || async move {
                on_core.resume().unwrap();
                task_state(on_core.as_ref(), task_id).await
            })
            .await;
        assert_match_object(
            &state,
            &json!({ "checkpoint": { "phase": "execute", "arguments": {}, "replay": "unsafe" } }),
        );
        assert_eq!(settle(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let result = results(&entries).into_iter().next();
        assert_match_object(
            &js_of(&result),
            &json!({ "isError": true, "details": { "run": 1 } }),
        );
        assert_eq!(
            text(result.as_ref()),
            "run 1\n|<harness>\n[error] Tool work was interrupted and may have partially run\n</harness>"
        );
        assert_eq!(
            live(opened.harness.as_ref(), opened.root.id()).await,
            Some(json!({}))
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reruns_a_safe_tool_whose_running_slot_a_crash_after_its_intent_lost_or_a_sibling_stored_and_shows_it_running()
     {
        for sibling in [false, true] {
            let (_directory, path) = sqlite_path();
            let setup = chat_setup(RegisterFauxProviderOptions::default());
            // The running slot is presentation, held in memory; no deadline stores it before the crash.
            setup.settings.lock().progress = Some(PartialProgressPolicy {
                partial_interval_ms: None,
                output_interval_ms: None,
                persist_within_ms: Some(f64::INFINITY),
            });
            let started = deferred::<()>();
            let runs = Arc::new(AtomicUsize::new(0));
            let reopened: Arc<Mutex<Option<Arc<dyn Harness>>>> = Arc::default();
            let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
            let (reached, read, record) = (started.clone(), reopened.clone(), seen.clone());
            add_tool(
                &setup.registry,
                tool(
                    "work",
                    Arc::new(move |_args, api, call_context| {
                        let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                        let (reached, read, record) =
                            (reached.clone(), read.clone(), record.clone());
                        async move {
                            if run == 1 {
                                reached.resolve(());
                                aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                            }
                            let harness = read.lock().clone().expect("the reopened Harness");
                            let live = harness
                                .snapshot(
                                    &LIVE_DOC.erased(),
                                    DocArgs::owned(ROOT_CONVERSATION_ID),
                                    &call_context,
                                )
                                .await?
                                .map(|value| value.to_value());
                            let task_id = json!(api.task_id());
                            let status = live
                                .as_ref()
                                .and_then(|live| live["tools"].as_array())
                                .and_then(|slots| {
                                    slots.iter().find(|slot| slot["taskId"] == task_id)
                                })
                                .and_then(|slot| slot["status"].as_str())
                                .map(str::to_owned);
                            record.lock().push(status);
                            Ok(empty())
                        }
                        .boxed()
                    }),
                    Some(ToolReplay::Safe),
                ),
                None,
            );
            // A sibling that ends once `work` started: its result commit reads `pi.live`, which stores what is held
            // there.
            let waited = started.clone();
            add_tool(
                &setup.registry,
                tool(
                    "quick",
                    Arc::new(move |_args, _api, _call_context| {
                        let waited = waited.clone();
                        async move {
                            waited.promise.await?;
                            Ok(empty())
                        }
                        .boxed()
                    }),
                    None,
                ),
                None,
            );
            let mut calls = vec![
                faux_tool_call(
                    "work",
                    Default::default(),
                    FauxToolCallOptions {
                        id: Some("w".to_owned()),
                    },
                )
                .into(),
            ];
            if sibling {
                calls.push(
                    faux_tool_call(
                        "quick",
                        Default::default(),
                        FauxToolCallOptions {
                            id: Some("q".to_owned()),
                        },
                    )
                    .into(),
                );
            }
            setup.faux.set_responses(vec![
                faux_assistant_message(
                    calls,
                    FauxAssistantMessageOptions {
                        stop_reason: Some(StopReason::ToolUse),
                        ..Default::default()
                    },
                )
                .into(),
                done(),
            ]);
            let crashed = open(&path, &setup, None).await;
            let id = crashed
                .root
                .submit(input("go"), &context())
                .await
                .unwrap()
                .id();
            started.promise.clone().await.unwrap();
            let root_id = crashed.root.id();
            async fn slot(
                harness: &dyn Harness,
                root: ConversationId,
                name: &str,
            ) -> Option<JsonValue> {
                live(harness, root).await.and_then(|live| {
                    live["tools"]
                        .as_array()
                        .and_then(|slots| slots.iter().find(|each| each["name"] == name).cloned())
                })
            }
            let work_id: TaskId = serde_json::from_value(
                slot(crashed.harness.as_ref(), root_id, "work")
                    .await
                    .unwrap()["taskId"]
                    .clone(),
            )
            .unwrap();
            if sibling {
                let harness = crashed.harness.clone();
                wait_for(
                    move || {
                        let harness = harness.clone();
                        async move {
                            slot(harness.as_ref(), root_id, "quick")
                                .await
                                .is_some_and(|slot| slot["status"] == "done")
                        }
                        .boxed()
                    },
                    None,
                )
                .await;
            }
            // The process dies here: another one opens the same database, without the held presentation.
            let next = open_chat(storage(&path).await, &setup, OpenChatOptions::default())
                .await
                .unwrap();
            *reopened.lock() = Some(next.harness.clone());
            assert_match_object(
                &task_state(next.harness.as_ref(), work_id).await,
                &json!({ "checkpoint": { "phase": "execute" } }),
            );
            assert_eq!(
                slot(next.harness.as_ref(), root_id, "work").await.unwrap()["status"],
                if sibling { "running" } else { "pending" }
            );
            next.harness.resume().unwrap();
            assert_eq!(settle(next.harness.as_ref(), id).await["status"], "done");
            // The rerun shows the slot running again.
            assert_eq!(*seen.lock(), vec![Some("running".to_owned())]);
            let entries = all_entries(next.root.as_ref(), None).await.unwrap();
            let result = results(&entries)
                .into_iter()
                .find(|message| message.tool_call_id == "w")
                .unwrap();
            assert!(!result.is_error);
            next.harness.close(&context()).await.unwrap();
            crashed.harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn reruns_a_tool_only_when_both_the_stored_and_the_current_replay_policy_are_safe() {
        let cases = [
            (ToolReplay::Safe, ToolReplay::Safe, true),
            (ToolReplay::Safe, ToolReplay::Unsafe, false),
            (ToolReplay::Unsafe, ToolReplay::Safe, false),
        ];
        for (stored, current, reruns) in cases {
            let (_directory, path) = sqlite_path();
            let setup = chat_setup(RegisterFauxProviderOptions::default());
            let blocking = blocking_tool("work", Some(stored));
            let registration = add_tool(&setup.registry, blocking.registration.clone(), None);
            setup.faux.set_responses(vec![call("work", None), done()]);
            let opened = open(&path, &setup, None).await;
            let id = opened
                .root
                .submit(input("go"), &context())
                .await
                .unwrap()
                .id();
            blocking.started.promise.clone().await.unwrap();
            opened.harness.close(&context()).await.unwrap();

            registration.dispose();
            let mut replaced = blocking.registration.clone();
            replaced.replay = Some(current);
            add_tool(&setup.registry, replaced, None);
            let opened = open(&path, &setup, None).await;
            assert_eq!(settle(opened.harness.as_ref(), id).await["status"], "done");
            let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
            let result = results(&entries).into_iter().next().unwrap();
            assert_eq!(
                blocking.runs.load(Ordering::SeqCst),
                if reruns { 2 } else { 1 }
            );
            assert_eq!(result.is_error, !reruns);
            if reruns {
                assert_eq!(text(Some(&result)), "run 2\n");
            }
            opened.harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn reruns_a_safe_tool_with_the_environment_of_the_conversation_s_cwd_at_rerun_and_not_once_it_is_deselected()
     {
        for change in ["cwd", "deselect"] {
            let (_directory, path) = sqlite_path();
            let setup = chat_setup(RegisterFauxProviderOptions::default());
            let cwds: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
            let started = deferred::<()>();
            let (record, reached) = (cwds.clone(), started.clone());
            let work = tool(
                "work",
                Arc::new(move |_args, api, call_context| {
                    let (record, reached) = (record.clone(), reached.clone());
                    async move {
                        let count = {
                            let mut cwds = record.lock();
                            cwds.push(api.env().map(|env| env.cwd().to_owned()));
                            cwds.len()
                        };
                        if count == 1 {
                            reached.resolve(());
                            aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                        }
                        Ok(empty())
                    }
                    .boxed()
                }),
                Some(ToolReplay::Safe),
            );
            add_tool(&setup.registry, work, None);
            setup.faux.set_responses(vec![call("work", None), done()]);
            let env: EnvBuilder = Arc::new(|target, _context| {
                let cwd = target.cwd.unwrap_or_else(|| "/".to_owned());
                async move {
                    Ok(Some(
                        Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
                            cwd,
                            shell_path: None,
                            shell_env: None,
                            watch: None,
                        })) as Arc<dyn ExecutionEnv>,
                    ))
                }
                .boxed()
            });
            let reopen = || {
                let env = env.clone();
                let path = path.clone();
                let setup = &setup;
                async move {
                    let opened = open_chat(
                        storage(&path).await,
                        setup,
                        OpenChatOptions {
                            env: Some(ChatEnv::Builder(env)),
                        },
                    )
                    .await
                    .unwrap();
                    opened.harness.resume().unwrap();
                    opened
                }
            };
            let opened = reopen().await;
            opened
                .root
                .configure(
                    AgentChange {
                        cwd: Some(Some("/one".to_owned())),
                        ..AgentChange::default()
                    },
                    &context(),
                )
                .await
                .unwrap();
            let id = opened
                .root
                .submit(input("go"), &context())
                .await
                .unwrap()
                .id();
            started.promise.clone().await.unwrap();
            opened
                .root
                .configure(
                    if change == "cwd" {
                        AgentChange {
                            cwd: Some(Some("/two".to_owned())),
                            ..AgentChange::default()
                        }
                    } else {
                        AgentChange {
                            extensions: Some(Some(ExtensionsChange::Exactly(Vec::new()))),
                            ..AgentChange::default()
                        }
                    },
                    &context(),
                )
                .await
                .unwrap();
            opened.harness.close(&context()).await.unwrap();

            let opened = reopen().await;
            assert_eq!(settle(opened.harness.as_ref(), id).await["status"], "done");
            let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
            let result = results(&entries).into_iter().next().unwrap();
            if change == "cwd" {
                assert_eq!(
                    *cwds.lock(),
                    vec![Some("/one".to_owned()), Some("/two".to_owned())]
                );
                assert!(!result.is_error);
            } else {
                // A tool that no longer resolves is treated as unsafe: interrupted, not rerun.
                assert_eq!(*cwds.lock(), vec![Some("/one".to_owned())]);
                assert!(text(Some(&result)).contains("was interrupted"));
            }
            opened.harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn reruns_beforetool_when_interrupted_before_intent_and_executes_once() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let runs = Arc::new(AtomicUsize::new(0));
        let counted = runs.clone();
        add_tool(
            &setup.registry,
            tool(
                "work",
                Arc::new(move |_args, _api, _call_context| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    async {
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(Vec::new().into()),
                            ..Default::default()
                        }))
                    }
                    .boxed()
                }),
                None,
            ),
            None,
        );
        let reached = deferred::<()>();
        let asked = Arc::new(AtomicUsize::new(0));
        let decisions: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let (hooked, record, reach) = (asked.clone(), decisions.clone(), reached.clone());
        add_hooks(
            &setup.registry,
            &*TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(move |_call, api, hook_context| {
                    let attempt = hooked.fetch_add(1, Ordering::SeqCst) + 1;
                    let (record, reach) = (record.clone(), reach.clone());
                    async move {
                        // A durable first-writer-wins decision survives the rerun.
                        let decision = api
                            .memo_or(
                                "test:decision",
                                json!(format!("attempt {attempt}")),
                                &hook_context,
                            )
                            .await?;
                        record.lock().push(decision);
                        if attempt == 1 {
                            reach.resolve(());
                            aborted::<()>(hook_context.abort_signal().unwrap().clone()).await?;
                        }
                        Ok(None)
                    }
                    .boxed()
                })),
                after_tool: None,
            },
            None,
        );
        setup.faux.set_responses(vec![call("work", None), done()]);
        let opened = open(&path, &setup, None).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        reached.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup, None).await;
        assert_eq!(settle(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(
            [asked.load(Ordering::SeqCst), runs.load(Ordering::SeqCst)],
            [2, 1]
        );
        assert_eq!(
            *decisions.lock(),
            vec![json!("attempt 1"), json!("attempt 1")]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reruns_the_generation_tools_phase_interrupted_before_its_commit() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            tool(
                "work",
                Arc::new(|_args, _api, _call_context| {
                    async {
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(Vec::new().into()),
                            ..Default::default()
                        }))
                    }
                    .boxed()
                }),
                None,
            ),
            None,
        );
        let reached = deferred::<()>();
        let observed = Arc::new(AtomicUsize::new(0));
        let (counted, reach) = (observed.clone(), reached.clone());
        add_hooks(
            &setup.registry,
            &*GENERATION_TASK,
            GenerationHooks {
                after_tools: Some(Arc::new(move |_assistant, _results, _api, hook_context| {
                    let count = counted.fetch_add(1, Ordering::SeqCst) + 1;
                    let reach = reach.clone();
                    async move {
                        if count == 1 {
                            reach.resolve(());
                            aborted::<()>(hook_context.abort_signal().unwrap().clone()).await?;
                        }
                        Ok(None)
                    }
                    .boxed()
                })),
                ..GenerationHooks::default()
            },
            None,
        );
        setup.faux.set_responses(vec![call("work", None), done()]);
        let opened = open(&path, &setup, None).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        reached.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup, None).await;
        assert_eq!(settle(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(observed.load(Ordering::SeqCst), 2);
        let kinds: Vec<String> = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.kind)
            .collect();
        assert_eq!(
            kinds,
            [
                "pi.user",
                "pi.system",
                "pi.assistant",
                "pi.tool-result",
                "pi.assistant"
            ]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_an_aborted_tool_with_its_partial_output_and_continues_the_run() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let BlockingTool {
            registration,
            started,
            ..
        } = blocking_tool("work", None);
        add_tool(&setup.registry, registration, None);
        setup.faux.set_responses(vec![call("work", None), done()]);
        let opened = open(&path, &setup, None).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        started.promise.clone().await.unwrap();
        let task_id = tool_task_id(opened.harness.as_ref()).await;
        assert_eq!(
            opened
                .harness
                .abort_task(task_id, &context())
                .await
                .unwrap(),
            AbortTaskResult::Marked
        );
        let settled = js_of(
            &opened
                .harness
                .wait_for_task(task_id, &context())
                .await
                .unwrap(),
        );
        let outcome = &settled["state"]["outcome"];
        assert_match_object(outcome, &json!({ "status": "aborted" }));
        assert!(outcome["result"]["entryId"].is_number());
        assert_eq!(
            js_of(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let result = results(&entries).into_iter().next();
        assert_eq!(
            text(result.as_ref()),
            "run 1\n|<harness>\n[error] Tool work was aborted\n</harness>"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_context_derivation_answer_a_faulted_tool_and_continues_the_run() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        // A result that is not strict JSON makes the result commit throw, so the scheduler faults the task.
        add_tool(
            &setup.registry,
            tool(
                "bad",
                Arc::new(|_args, _api, _call_context| {
                    async {
                        let mut deep = json!(1);
                        for _ in 0..=pi_js::depth::MAX_DEPTH {
                            deep = json!([deep]);
                        }
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(Vec::new().into()),
                            details: Some(json!({ "fn": deep })),
                            ..Default::default()
                        }))
                    }
                    .boxed()
                }),
                None,
            ),
            None,
        );
        let requests: Arc<Mutex<Vec<String>>> = Arc::default();
        let record = requests.clone();
        setup.faux.set_responses(vec![
            call("bad", None),
            FauxResponseStep::factory(move |request, _options, _state, _model| {
                let result = request.messages.iter().find_map(|message| match message {
                    Message::ToolResult(result) => Some(result),
                    _ => None,
                });
                record.lock().push(match result {
                    Some(result) => text(Some(result)),
                    None => "none".to_owned(),
                });
                Ok(faux_assistant_message(
                    faux_text("done"),
                    FauxAssistantMessageOptions::default(),
                ))
            }),
        ]);
        let opened = open(&path, &setup, None).await;
        let settled = js_of(
            &opened
                .root
                .submit(input("go"), &context())
                .await
                .unwrap()
                .wait(&context())
                .await
                .unwrap(),
        );
        assert_eq!(settled["status"], "done");
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert!(results(&entries).is_empty());
        assert_eq!(
            *requests.lock(),
            vec!["Tool result unavailable: history ends before this call completed.".to_owned()]
        );
        let conversation_id = opened.root.id();
        let tasks = harness_impl(opened.harness.as_ref())
            .expect("a Harness")
            .commit(
                Box::new(move |tx: &dyn pi_durable::types::Tx| -> BoxFuture<'_, _> {
                    async move {
                        let query = TaskQuery {
                            conversation_id: Some(conversation_id),
                            ..TaskQuery::default()
                        };
                        Ok(tx.scan_tasks(query, 20, None).await?.items)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let faulted = tasks
            .iter()
            .find(|task| task.kind == "pi.tool")
            .expect("a tool task");
        assert_match_object(
            &js_of(&faulted.state),
            &json!({ "status": "terminal", "outcome": { "status": "faulted" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_a_real_bash_command_interrupted_by_close_and_reopen_then_finishes_the_run() {
        let (_directory, path) = sqlite_path();
        let env: Arc<dyn ExecutionEnv> = Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: path.parent().unwrap().to_string_lossy().into_owned(),
            shell_path: None,
            shell_env: None,
            watch: None,
        }));
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, create_bash_tool(None), None);
        let mut arguments = pi_ai::types::JsonObject::new();
        arguments.insert("command".to_owned(), json!("echo started; sleep 30"));
        setup.faux.set_responses(vec![
            faux_assistant_message(
                faux_tool_call(
                    "bash",
                    arguments,
                    FauxToolCallOptions {
                        id: Some("b".to_owned()),
                    },
                ),
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..Default::default()
                },
            )
            .into(),
            done(),
        ]);
        let opened = open(&path, &setup, Some(env.clone())).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let (harness, root_id) = (opened.harness.clone(), opened.root.id());
        wait_for(
            move || {
                let harness = harness.clone();
                async move {
                    live(harness.as_ref(), root_id)
                        .await
                        .is_some_and(|live| live["tools"][0]["output"] == "started\n")
                }
                .boxed()
            },
            None,
        )
        .await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup, Some(env)).await;
        assert_eq!(settle(opened.harness.as_ref(), id).await["status"], "done");
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let result = results(&entries).into_iter().next();
        assert_eq!(
            text(result.as_ref()),
            "started\n|<harness>\n[error] Tool bash was interrupted and may have partially run\n</harness>"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn clears_the_interrupted_attempt_s_progress_before_a_safe_rerun() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let started = [deferred::<()>(), deferred::<()>()];
        let runs = Arc::new(AtomicUsize::new(0));
        let reached = started.clone();
        let diagnostic = |message: &str| {
            serde_json::from_value::<pi_durable::harness::types::ToolDiagnostic>(
                json!({ "severity": "info", "message": message }),
            )
            .unwrap()
        };
        add_tool(
            &setup.registry,
            tool(
                "work",
                Arc::new(move |_args, api, call_context| {
                    let run = runs.fetch_add(1, Ordering::SeqCst);
                    let reached = reached[run].clone();
                    async move {
                        if run == 0 {
                            api.diagnostic(diagnostic("first a"))?;
                            api.diagnostic(diagnostic("first b"))?;
                            api.details(json!({ "run": 1, "extra": true }), &call_context)
                                .await?;
                        } else {
                            api.diagnostic(diagnostic("second"))?;
                            api.details(json!({ "run": 2 }), &call_context).await?;
                        }
                        reached.resolve(());
                        aborted::<()>(call_context.abort_signal().unwrap().clone()).await?;
                        Ok(empty())
                    }
                    .boxed()
                }),
                Some(ToolReplay::Safe),
            ),
            None,
        );
        setup.faux.set_responses(vec![call("work", None), done()]);
        let opened = open(&path, &setup, None).await;
        opened.root.submit(input("go"), &context()).await.unwrap();
        started[0].promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup, None).await;
        started[1].promise.clone().await.unwrap();
        let slot = live(opened.harness.as_ref(), opened.root.id())
            .await
            .unwrap()["tools"][0]
            .clone();
        assert_eq!(
            slot["diagnostics"],
            json!([{ "severity": "info", "message": "second" }])
        );
        assert_eq!(slot["details"], json!({ "run": 2 }));
        opened.harness.close(&context()).await.unwrap();
    }
}
