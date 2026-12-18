//! A nested call's subject (`ToolRegistration.subject`, `NestedToolExecutionResult.subject`): what a caller that lists
//! its calls keeps of one, from its recorded final arguments (repaired and rewritten by a hook, never what `execute` or
//! `cancel` does with the value they get; a park stores the recorded intent, so an abort or a wake after it reads it
//! too), and for a call that completed without error from its outcome too (its result's `structuredOutput` and
//! `details`). Kept for every ending after intent (done, an error result, an error, an invalid park, aborted while
//! running or parked, interrupted by a restart, cut off `restartLimit` times), none before intent (unresolved, invalid,
//! blocked, aborted at its gate), none on the abort attempt that skips the hooks, none for a model-issued call (whose
//! assistant entry keeps the request). Called once per settling attempt: again when a crash cuts the attempt off before
//! its commit or an abort wins it, never again for a stored result (a keyed replay). At most 1,024 UTF-16 code units of
//! compact JSON; a longer one, one too deep to copy, or an error is dropped whole with a `subject_dropped` warning and
//! an `extension_error` naming the tool's extension; none for a tool without `subject`; a stored result written before
//! subjects existed reads as one without.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs::entries::{ASSISTANT_ENTRY, TOOL_RESULT_ENTRY};
use pi_durable_rs::harness::define::{define_extension, define_tool};
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::tool::{NESTED_CALL_DOC, TOOL_TASK};
use pi_durable_rs::harness::types::{
    BeforeToolDecision, CommitValue, Conversation, Extension, GateSleep, Harness, JsonMap,
    NestedCallOptions, NestedToolExecutionResult, ToolExecute, ToolExecutionApi,
    ToolExecutionResult, ToolHooks, ToolOutcome, ToolPark, ToolRegistration, ToolReplay,
    ToolReturn, ToolSubject,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::types::{DocArgs, JoinPolicy, Session, SubmissionId, TaskId, TaskQuery};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{
    AssistantContent, Message, StopReason, TextContent, TextOrImageContent,
};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{obj, opt, str};
use serde_json::{Value as JsonValue, json};
use tempfile::TempDir;

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat,
};
use crate::codemode_park_support::harness_commit;
use crate::harness_support::{add_hooks, add_tool};
use crate::harness_turn_limit::{KillableStorage, Killed, open_killable};
use crate::live_support::nested_results;
use crate::session_support::{assert_match_object, context, plain_error, started};
use crate::task_support::{aborted, deferred, eventually};

const HOUR: f64 = 60.0 * 60.0 * 1000.0;

type Results = Arc<Mutex<Vec<NestedToolExecutionResult>>>;

fn parameters() -> JsonValue {
    obj([("path", opt(str()).into()), ("content", opt(str()).into())]).into_value()
}

/// `execute` from an async closure.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

fn text_result(text: impl Into<String>) -> ToolExecutionResult {
    ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(text.into()))].into()),
        ..ToolExecutionResult::default()
    }
}

/// The `path` argument.
fn path_arg(args: &JsonValue) -> String {
    args.get("path")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// A tool that answers `wrote <path>`.
fn wrote() -> ToolExecute {
    execute(|args, _api, _context| async move {
        Ok(ToolReturn::Result(text_result(format!(
            "wrote {}",
            path_arg(&args)
        ))))
    })
}

/// `{ path }` of the arguments, `""` without one.
fn path_subject(args: &JsonMap) -> JsonMap {
    JsonMap::from_iter([(
        "path".to_owned(),
        args.get("path").cloned().unwrap_or_else(|| json!("")),
    )])
}

fn registration(name: &str, execute: ToolExecute) -> ToolRegistration {
    ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: parameters(),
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
        execute,
        cancel: None,
    }
}

/// A file-like tool whose subject is the path it acts on, counting its `subject` calls.
struct FileTool {
    registration: ToolRegistration,
    subjects: Arc<AtomicUsize>,
}

impl FileTool {
    fn subject_calls(&self) -> usize {
        self.subjects.load(Ordering::SeqCst)
    }
}

fn file_tool(
    name: &str,
    execute: ToolExecute,
    extra: impl FnOnce(&mut ToolRegistration),
) -> FileTool {
    let subjects = Arc::new(AtomicUsize::new(0));
    let counted = subjects.clone();
    let mut tool = registration(name, execute);
    tool.subject = Some(Arc::new(move |args, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Ok(path_subject(args))
    }));
    extra(&mut tool);
    FileTool {
        registration: define_tool(tool),
        subjects,
    }
}

/// A `batch` tool running `execute`, with `extra`.
fn batch(execute: ToolExecute, extra: impl FnOnce(&mut ToolRegistration)) -> ToolRegistration {
    let mut tool = registration("batch", execute);
    extra(&mut tool);
    define_tool(tool)
}

/// A caller that runs `calls` as nested calls one after another and keeps their results.
fn caller(setup: &ChatSetup, calls: Vec<(&str, JsonValue)>) -> Results {
    caller_with(setup, calls, |_| {})
}

fn caller_with(
    setup: &ChatSetup,
    calls: Vec<(&str, JsonValue)>,
    extra: impl FnOnce(&mut ToolRegistration),
) -> Results {
    let results: Results = Arc::default();
    let calls: Arc<Vec<(String, JsonValue)>> = Arc::new(
        calls
            .into_iter()
            .map(|(name, args)| (name.to_owned(), args))
            .collect(),
    );
    let kept = results.clone();
    add_tool(
        &setup.registry,
        batch(
            execute(move |_args, api, call_context| {
                let (calls, kept) = (calls.clone(), kept.clone());
                async move {
                    for (name, args) in calls.iter() {
                        let result = api
                            .execute_tool(name, args.clone(), &call_context, None)
                            .await?;
                        kept.lock().push(result);
                    }
                    Ok(ToolReturn::Result(ToolExecutionResult::default()))
                }
            }),
            extra,
        ),
        None,
    );
    results
}

fn call(name: &str, args: JsonValue) -> FauxResponseStep {
    let JsonValue::Object(args) = args else {
        panic!("call arguments are an object");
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
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> pi_durable_rs::harness::types::SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn as_json(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).expect("a JSON value")
}

async fn open_memory(setup: &ChatSetup) -> OpenedChat {
    open_chat(
        Arc::new(MemoryStorage::new()),
        setup,
        OpenChatOptions::default(),
    )
    .await
    .unwrap()
}

async fn open_sqlite(path: &PathBuf, setup: &ChatSetup) -> OpenedChat {
    let storage = open_node_sqlite_storage(path, Default::default())
        .await
        .unwrap();
    open_chat(Arc::new(storage), setup, OpenChatOptions::default())
        .await
        .unwrap()
}

/// Submit `go` to `root` and return how the submission settled.
async fn submit_and_wait(root: &dyn Conversation) -> JsonValue {
    let settled = root
        .submit(input("go"), &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
    as_json(&settled)["status"].clone()
}

/// Reacquire submission `id` on `harness` and return how it settled.
async fn settled_by_id(harness: &dyn Harness, id: SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("the submission");
    as_json(&submission.wait(&context()).await.unwrap())["status"].clone()
}

async fn run_once(setup: &ChatSetup, responses: Vec<FauxResponseStep>) -> Arc<dyn Harness> {
    setup.faux.set_responses(responses);
    let opened = open_memory(setup).await;
    assert_eq!(submit_and_wait(opened.root.as_ref()).await, "done");
    opened.harness
}

fn sqlite_path() -> (TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-nested-subject-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

/// A `beforeTool` hook that moves every nested call's path under `final/`: the recorded intent differs from the
/// request.
fn rewrite_paths(setup: &ChatSetup) {
    add_hooks(
        &setup.registry,
        &TOOL_TASK,
        ToolHooks {
            before_tool: Some(Arc::new(|hook_call, _api, _context| {
                let decision = hook_call.parent.is_some().then(|| {
                    let mut arguments = hook_call.call.arguments.to_object();
                    let path = format!("final/{}", path_arg(&JsonValue::Object(arguments.clone())));
                    arguments.insert("path".to_owned(), json!(path));
                    BeforeToolDecision {
                        arguments: Some(arguments),
                        ..BeforeToolDecision::default()
                    }
                });
                async move { Ok(decision) }.boxed()
            })),
            ..ToolHooks::default()
        },
        None,
    );
}

/// A tool body that changes the value it was given before it acts: the subject must not see it.
fn mutating(execute: ToolExecute) -> ToolExecute {
    Arc::new(move |mut args, api, call_context| {
        args["path"] = json!("mutated");
        execute(args, api, call_context)
    })
}

fn codes(result: &NestedToolExecutionResult) -> Vec<Option<String>> {
    result
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.clone())
        .collect()
}

fn subject_path(result: &NestedToolExecutionResult) -> Option<JsonValue> {
    result
        .subject
        .as_ref()
        .and_then(|subject| subject.get("path").cloned())
}

/// `{ path }` as a subject.
fn path(path: &str) -> Option<JsonMap> {
    Some(JsonMap::from_iter([("path".to_owned(), json!(path))]))
}

/// The ID of the conversation's first submission, once submitted.
async fn submit(root: &dyn Conversation) -> SubmissionId {
    root.submit(input("go"), &context()).await.unwrap().id()
}

mod by_its_ending {
    use super::*;

    #[tokio::test]
    async fn keeps_the_subject_of_a_call_that_completed_from_its_final_arguments() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        // Repaired, then replaced by a hook: the subject reads the recorded intent, not what the body did to its value.
        let write = file_tool(
            "write",
            mutating(execute(|_args, _api, _context| async {
                Ok(ToolReturn::Result(text_result("wrote")))
            })),
            |tool| {
                tool.prepare_arguments = Some(Arc::new(|args| {
                    let mut args = args.clone();
                    args["path"] = json!(format!("./{}", path_arg(&args)));
                    Ok(args)
                }));
            },
        );
        add_tool(&setup.registry, write.registration.clone(), None);
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|hook_call, _api, _context| {
                    let decision = hook_call.parent.is_some().then(|| {
                        let mut arguments = hook_call.call.arguments.to_object();
                        let path =
                            format!("{}.md", path_arg(&JsonValue::Object(arguments.clone())));
                        arguments.insert("path".to_owned(), json!(path));
                        BeforeToolDecision {
                            arguments: Some(arguments),
                            ..BeforeToolDecision::default()
                        }
                    });
                    async move { Ok(decision) }.boxed()
                })),
                ..ToolHooks::default()
            },
            None,
        );
        let results = caller(
            &setup,
            vec![(
                "write",
                json!({ "path": "notes", "content": "x".repeat(5000) }),
            )],
        );
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let first = results.lock()[0].clone();
        assert!(!first.is_error);
        assert_eq!(first.subject, path("./notes.md"));
        assert!(first.diagnostics.is_empty());
        assert_eq!(write.subject_calls(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_subject_of_a_call_that_returned_an_error_result_and_of_one_that_failed() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let refused = file_tool(
            "refused",
            execute(|_args, _api, _context| async {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    is_error: Some(true),
                    ..text_result("read-only")
                }))
            }),
            |_| {},
        );
        add_tool(&setup.registry, refused.registration, None);
        let fails = file_tool(
            "throws",
            execute(|_args, _api, _context| async { Err(plain_error("disk full")) }),
            |_| {},
        );
        add_tool(&setup.registry, fails.registration, None);
        let results = caller(
            &setup,
            vec![
                ("refused", json!({ "path": "a.txt" })),
                ("throws", json!({ "path": "b.txt" })),
            ],
        );
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let ended: Vec<_> = results
            .lock()
            .iter()
            .map(|result| {
                (
                    result.is_error,
                    result.subject.clone(),
                    result.diagnostics.last().and_then(|last| last.code.clone()),
                )
            })
            .collect();
        assert_eq!(
            ended,
            [
                (true, path("a.txt"), None),
                (true, path("b.txt"), Some("tool_error".to_owned())),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_subject_of_a_call_aborted_while_it_ran_and_of_one_aborted_while_it_was_parked_its_recorded_intent()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        rewrite_paths(&setup);
        let running = deferred::<()>();
        let hang = {
            let running = running.clone();
            file_tool(
                "hang",
                mutating(execute(move |_args, _api, call_context| {
                    let running = running.clone();
                    async move {
                        running.resolve(());
                        aborted(call_context.abort_signal().unwrap().clone()).await
                    }
                })),
                |_| {},
            )
        };
        add_tool(&setup.registry, hang.registration, None);
        let parked = deferred::<()>();
        let park = {
            let parked = parked.clone();
            file_tool(
                "park",
                execute(move |_args, api, _context| {
                    let parked = parked.clone();
                    async move {
                        parked.resolve(());
                        // A park for the call's own time: only its caller's end aborts it.
                        Ok(ToolReturn::park(ToolPark::Sleep {
                            checkpoint: None,
                            until: Some(api.now()? + HOUR),
                            signals: None,
                        }))
                    }
                }),
                |tool| {
                    tool.cancel = Some(Arc::new(|mut args, _api, _context| {
                        args["path"] = json!("changed");
                        async { Ok(()) }.boxed()
                    }));
                },
            )
        };
        add_tool(&setup.registry, park.registration, None);
        let (on_running, on_parked) = (running.clone(), parked.clone());
        add_tool(
            &setup.registry,
            batch(
                execute(move |_args, api, call_context| {
                    let (running, parked) = (on_running.clone(), on_parked.clone());
                    async move {
                        for (name, file) in [("hang", "running.txt"), ("park", "parked.txt")] {
                            let api = api.clone();
                            let call_context = call_context.clone();
                            let call = async move {
                                api.execute_tool(name, json!({ "path": file }), &call_context, None)
                                    .await
                            }
                            .boxed();
                            drop(tokio::spawn(started(call).await));
                        }
                        running.promise.await?;
                        parked.promise.await?;
                        // Returning leaves both: the caller aborts them before it settles.
                        Ok(ToolReturn::Result(ToolExecutionResult::default()))
                    }
                }),
                |_| {},
            ),
            None,
        );
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_memory(&setup).await;
        let stored = nested_results(opened.harness.as_ref());
        assert_eq!(submit_and_wait(opened.root.as_ref()).await, "done");
        opened.harness.wait_for_idle(&context()).await.unwrap();
        let mut ended: Vec<_> = stored
            .lock()
            .values()
            .map(|result| (subject_path(result), codes(result)))
            .collect();
        ended.sort_by_key(|(path, _)| path.as_ref().map(ToString::to_string));
        assert_eq!(
            ended,
            [
                (
                    Some(json!("final/parked.txt")),
                    vec![Some("aborted".to_owned())]
                ),
                (
                    Some(json!("final/running.txt")),
                    vec![Some("aborted".to_owned())]
                ),
            ]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_subject_of_a_call_a_restart_interrupted_its_recorded_intent() {
        let (_directory, file) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        rewrite_paths(&setup);
        let running = deferred::<()>();
        let runs = Arc::new(AtomicUsize::new(0));
        let unsafe_tool = {
            let running = running.clone();
            file_tool(
                "unsafe",
                mutating(execute(move |_args, _api, call_context| {
                    let running = running.clone();
                    async move {
                        running.resolve(());
                        aborted(call_context.abort_signal().unwrap().clone()).await
                    }
                })),
                |_| {},
            )
        };
        add_tool(&setup.registry, unsafe_tool.registration, None);
        let results: Results = Arc::default();
        {
            let (results, runs) = (results.clone(), runs.clone());
            add_tool(
                &setup.registry,
                batch(
                    execute(move |_args, api, call_context| {
                        let (results, runs) = (results.clone(), runs.clone());
                        async move {
                            runs.fetch_add(1, Ordering::SeqCst);
                            let result = api
                                .execute_tool(
                                    "unsafe",
                                    json!({ "path": "half.txt" }),
                                    &call_context,
                                    None,
                                )
                                .await?;
                            results.lock().push(result);
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                    }),
                    |tool| tool.replay = Some(ToolReplay::Safe),
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_sqlite(&file, &setup).await;
        let id = submit(opened.root.as_ref()).await;
        running.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        let opened = open_sqlite(&file, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(settled_by_id(opened.harness.as_ref(), id).await, "done");
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        let last = results.lock().last().cloned().unwrap();
        assert!(last.is_error);
        assert_eq!(last.subject, path("final/half.txt"));
        assert_eq!(codes(&last), [Some("interrupted".to_owned())]);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_subject_of_a_call_cut_off_restart_limit_times_which_ends_without_running_again()
     {
        let (_directory, file) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.settings.lock().restart_limit = Some(1.0);
        let running = deferred::<()>();
        let runs = Arc::new(AtomicUsize::new(0));
        let heavy = {
            let (running, runs) = (running.clone(), runs.clone());
            file_tool(
                "heavy",
                execute(move |_args, _api, call_context| {
                    let (running, runs) = (running.clone(), runs.clone());
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        running.resolve(());
                        aborted(call_context.abort_signal().unwrap().clone()).await
                    }
                }),
                |tool| tool.replay = Some(ToolReplay::Safe),
            )
        };
        add_tool(&setup.registry, heavy.registration, None);
        // The caller parks on the call, so the crash cuts off only the call.
        let results: Results = Arc::default();
        {
            let results = results.clone();
            add_tool(
                &setup.registry,
                batch(
                    execute(move |_args, api, call_context| {
                        let results = results.clone();
                        async move {
                            let handle = api
                                .execute_tool_started(
                                    "heavy",
                                    json!({ "path": "big.bin" }),
                                    &call_context,
                                    Some(NestedCallOptions {
                                        key: Some("h".to_owned()),
                                        progress: None,
                                        namespace: None,
                                    }),
                                )
                                .await?;
                            if api.wake().is_none() {
                                return Ok(ToolReturn::park(ToolPark::Wait {
                                    checkpoint: None,
                                    on: vec![handle.task_id()],
                                    policy: JoinPolicy::Any,
                                }));
                            }
                            let result = handle.result(&call_context).await?;
                            results.lock().push(result);
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                    }),
                    |_| {},
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let killed = Killed::default();
        let opened = open_killable(&file, &setup).await.resumed();
        let id = submit(opened.root.as_ref()).await;
        running.promise.clone().await.unwrap();
        opened.kill(&killed);
        let opened = open_killable(&file, &setup).await.resumed();
        assert_eq!(settled_by_id(opened.harness.as_ref(), id).await, "done");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let first = results.lock()[0].clone();
        assert!(first.is_error);
        assert_eq!(first.subject, path("big.bin"));
        assert_eq!(codes(&first), [Some("restart_limit".to_owned())]);
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    #[tokio::test]
    async fn has_no_subject_for_a_call_that_never_reached_intent_unresolved_invalid_or_blocked() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let write = file_tool("write", wrote(), |_| {});
        add_tool(&setup.registry, write.registration.clone(), None);
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|hook_call, _api, _context| {
                    let blocked = hook_call.parent.is_some()
                        && hook_call.call.arguments.to_value()["path"] == "secret.txt";
                    let decision = blocked.then(|| BeforeToolDecision {
                        block: Some("no".to_owned()),
                        ..BeforeToolDecision::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                ..ToolHooks::default()
            },
            None,
        );
        let results = caller(
            &setup,
            vec![
                ("missing", json!({ "path": "a.txt" })),
                ("write", json!({ "path": { "not": "a string" } })),
                ("write", json!({ "path": "secret.txt" })),
            ],
        );
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let ended: Vec<_> = results
            .lock()
            .iter()
            .map(|result| {
                (
                    result.diagnostics[0].code.clone().unwrap(),
                    as_json(result).get("subject").is_some(),
                )
            })
            .collect();
        assert_eq!(
            ended,
            [
                ("tool_unavailable".to_owned(), false),
                ("invalid_arguments".to_owned(), false),
                ("blocked".to_owned(), false),
            ]
        );
        assert_eq!(write.subject_calls(), 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn has_no_subject_for_a_call_aborted_while_its_gate_held_it_before_intent() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let write = file_tool("write", wrote(), |_| {});
        add_tool(&setup.registry, write.registration.clone(), None);
        let gated = deferred::<()>();
        {
            let gated = gated.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(move |hook_call, api, _context| {
                        let gated = gated.clone();
                        async move {
                            if hook_call.parent.is_none() {
                                return Ok(None);
                            }
                            gated.resolve(());
                            Ok(Some(BeforeToolDecision {
                                sleep: Some(GateSleep {
                                    until: Some(api.now()? + HOUR),
                                    signals: None,
                                }),
                                ..BeforeToolDecision::default()
                            }))
                        }
                        .boxed()
                    })),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        {
            let gated = gated.clone();
            add_tool(
                &setup.registry,
                batch(
                    execute(move |_args, api, call_context| {
                        let gated = gated.clone();
                        async move {
                            let call = {
                                let (api, call_context) = (api.clone(), call_context.clone());
                                async move {
                                    api.execute_tool(
                                        "write",
                                        json!({ "path": "held.txt" }),
                                        &call_context,
                                        None,
                                    )
                                    .await
                                }
                                .boxed()
                            };
                            drop(tokio::spawn(started(call).await));
                            gated.promise.await?;
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                    }),
                    |_| {},
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_memory(&setup).await;
        let stored = nested_results(opened.harness.as_ref());
        assert_eq!(submit_and_wait(opened.root.as_ref()).await, "done");
        opened.harness.wait_for_idle(&context()).await.unwrap();
        let held = stored.lock().values().next().cloned().unwrap();
        assert_eq!(codes(&held), [Some("aborted".to_owned())]);
        assert!(as_json(&held).get("subject").is_none());
        assert_eq!(write.subject_calls(), 0);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn never_asks_the_subject_of_a_model_issued_call() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let write = file_tool("write", wrote(), |_| {});
        add_tool(&setup.registry, write.registration.clone(), None);
        let harness = run_once(
            &setup,
            vec![call("write", json!({ "path": "a.txt" })), done()],
        )
        .await;
        assert_eq!(write.subject_calls(), 0);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_a_model_issued_call_s_request_in_its_assistant_entry_while_it_runs_with_a_hook_s_arguments()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            file_tool("write", wrote(), |_| {}).registration,
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|hook_call, _api, _context| {
                    let decision = (hook_call.call.name == "write").then(|| BeforeToolDecision {
                        arguments: Some(JsonMap::from_iter([("path".to_owned(), json!("actual"))])),
                        ..BeforeToolDecision::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                ..ToolHooks::default()
            },
            None,
        );
        setup
            .faux
            .set_responses(vec![call("write", json!({ "path": "requested" })), done()]);
        let opened = open_memory(&setup).await;
        submit_and_wait(opened.root.as_ref()).await;
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let asked = entries
            .iter()
            .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)))
            .filter_map(|entry| match entry.model.as_ref()?.first()? {
                Message::Assistant(message) => Some(message.clone()),
                _ => None,
            })
            .find(|message| {
                message
                    .content
                    .iter()
                    .any(|part| matches!(part, AssistantContent::ToolCall(_)))
            })
            .unwrap();
        let result = entries
            .iter()
            .find(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .unwrap();
        assert_match_object(
            &as_json(&result.model.as_ref().unwrap()[0]),
            &json!({ "content": [{ "type": "text", "text": "wrote actual" }] }),
        );
        // What a listing UI reads for a model-issued call is the request, which is why no subject is needed there.
        assert_match_object(
            &as_json(&asked.content[0]),
            &json!({ "type": "toolCall", "arguments": { "path": "requested" } }),
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

mod with_what_the_call_came_to {
    use super::*;

    /// A tool that opens a window (`details`) and answers its number (`structuredOutput`), its subject naming both, and
    /// the outcomes its `subject` saw.
    struct Opener {
        registration: ToolRegistration,
        seen: Arc<Mutex<Vec<Option<ToolOutcome>>>>,
    }

    fn opener(name: &str, execute: ToolExecute) -> Opener {
        let seen: Arc<Mutex<Vec<Option<ToolOutcome>>>> = Arc::default();
        let kept = seen.clone();
        let mut tool = registration(name, execute);
        tool.structured_output_schema = Some(obj([("window", opt(str()).into())]).into_value());
        tool.subject = Some(Arc::new(move |args, outcome| {
            kept.lock().push(outcome.cloned());
            let mut subject = path_subject(args);
            if let Some(outcome) = outcome {
                let window = outcome
                    .details
                    .as_ref()
                    .and_then(|details| details.get("window"))
                    .and_then(JsonValue::as_str)
                    .unwrap_or("undefined");
                subject.insert("window".to_owned(), json!(window));
            }
            Ok(subject)
        }));
        Opener {
            registration: define_tool(tool),
            seen,
        }
    }

    #[tokio::test]
    async fn gives_subject_the_result_s_structuredoutput_and_details_for_a_call_that_completed_without_error()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let open = opener(
            "open",
            execute(|_args, api, call_context| async move {
                api.details(json!({ "window": "w1" }), &call_context)
                    .await?;
                Ok(ToolReturn::Result(ToolExecutionResult {
                    structured_output: Some(json!({ "window": "w1" })),
                    ..text_result("opened")
                }))
            }),
        );
        add_tool(&setup.registry, open.registration.clone(), None);
        let results = caller(&setup, vec![("open", json!({ "path": "a" }))]);
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let first = results.lock()[0].clone();
        assert!(!first.is_error);
        assert_eq!(
            first.subject.map(JsonValue::Object),
            Some(json!({ "path": "a", "window": "w1" }))
        );
        assert_eq!(
            *open.seen.lock(),
            [Some(ToolOutcome {
                structured_output: Some(json!({ "window": "w1" })),
                details: Some(json!({ "window": "w1" })),
            })]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gives_subject_no_outcome_for_an_error_result_or_a_throw_its_recorded_intent_alone() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let refused = opener(
            "refused",
            execute(|_args, _api, _context| async {
                Ok(ToolReturn::Result(ToolExecutionResult {
                    is_error: Some(true),
                    ..text_result("no")
                }))
            }),
        );
        let threw = opener(
            "threw",
            execute(|_args, _api, _context| async { Err(plain_error("broken")) }),
        );
        add_tool(&setup.registry, refused.registration.clone(), None);
        add_tool(&setup.registry, threw.registration.clone(), None);
        let results = caller(
            &setup,
            vec![
                ("refused", json!({ "path": "r" })),
                ("threw", json!({ "path": "t" })),
            ],
        );
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let subjects: Vec<Option<JsonMap>> = results
            .lock()
            .iter()
            .map(|each| each.subject.clone())
            .collect();
        assert_eq!(subjects, [path("r"), path("t")]);
        let seen: Vec<Option<ToolOutcome>> = refused
            .seen
            .lock()
            .iter()
            .chain(threw.seen.lock().iter())
            .cloned()
            .collect();
        assert_eq!(seen, [None, None]);
        harness.close(&context()).await.unwrap();
    }
}

mod its_bound_and_failures {
    use super::*;

    /// A nested call's result and what the Harness reported.
    struct SubjectOf {
        result: NestedToolExecutionResult,
        reports: Vec<String>,
    }

    /// A tool whose subject is `subject`, called through one nested call.
    async fn subject_of(subject: ToolSubject) -> SubjectOf {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            file_tool("write", wrote(), |tool| tool.subject = Some(subject)).registration,
            None,
        );
        let results = caller(&setup, vec![("write", json!({ "path": "a.txt" }))]);
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        harness.close(&context()).await.unwrap();
        let result = results.lock()[0].clone();
        SubjectOf {
            result,
            reports: messages(&setup),
        }
    }

    /// The messages of the errors reported (`HarnessOptions.onReport`).
    fn messages(setup: &ChatSetup) -> Vec<String> {
        setup
            .reports
            .lock()
            .iter()
            .map(pi_durable_rs::errors::error_message)
            .collect()
    }

    fn returning(subject: JsonMap) -> ToolSubject {
        Arc::new(move |_args, _| Ok(subject.clone()))
    }

    fn of_path(path: String) -> ToolSubject {
        returning(JsonMap::from_iter([("path".to_owned(), json!(path))]))
    }

    #[tokio::test]
    async fn keeps_a_subject_of_exactly_1024_characters_of_compact_json() {
        // `{"path":"…"}` is 11 characters around the path.
        let SubjectOf { result, .. } = subject_of(of_path("p".repeat(1024 - 11))).await;
        let subject = JsonValue::Object(result.subject.clone().unwrap());
        assert_eq!(pi_durable_rs_js::stringify(&subject).len(), 1024);
        assert!(result.diagnostics.is_empty());
    }

    #[tokio::test]
    async fn drops_a_longer_subject_whole_never_cut_with_a_warning_the_call_s_result_is_otherwise_the_same()
     {
        let SubjectOf { result, reports } = subject_of(of_path("p".repeat(1024 - 10))).await;
        assert_eq!(result.subject, None);
        assert!(!result.is_error);
        assert_eq!(result.structured_output, Some(json!("wrote a.txt")));
        let message = "Tool write's subject has 1025 characters of JSON, more than 1024: not kept";
        assert_eq!(
            as_json(&result.diagnostics),
            json!([{ "severity": "warn", "code": "subject_dropped", "message": message }])
        );
        // The tool's bug reaches the host, not only the caller.
        assert_eq!(reports, [message]);
    }

    #[tokio::test]
    async fn reports_a_dropped_subject_as_the_failure_of_the_tool_s_extension_as_an_invalid_structured_output_is()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let provided = file_tool("provided", wrote(), |tool| {
            tool.subject = Some(Arc::new(|_args, _| Err(plain_error("no path"))));
        });
        let mut extension = Extension::new("myfiles");
        extension.tools = Some(vec![provided.registration]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        let results = caller(&setup, vec![("provided", json!({ "path": "a.txt" }))]);
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        harness.close(&context()).await.unwrap();
        assert_eq!(
            codes(&results.lock()[0]),
            [Some("subject_dropped".to_owned())]
        );
        assert_match_object(
            &as_json(&*setup.infos.lock()),
            &json!([{ "kind": "extension_error", "extension": "myfiles" }]),
        );
        assert_eq!(
            messages(&setup),
            ["Tool provided's subject() failed: no path"]
        );
    }

    #[tokio::test]
    async fn counts_utf_16_code_units_not_bytes_1024_of_multibyte_text_are_kept() {
        // 1,013 characters of three UTF-8 bytes each: 1,024 characters, 3,050 bytes, kept.
        let SubjectOf { result, .. } = subject_of(of_path("漢".repeat(1013))).await;
        assert_eq!(result.subject, path(&"漢".repeat(1013)));
        let subject = JsonValue::Object(result.subject.unwrap());
        assert_eq!(pi_durable_rs_js::stringify(&subject).len(), 3050);
    }

    #[tokio::test]
    async fn counts_a_character_outside_the_bmp_as_two_utf_16_code_units() {
        // 507 emoji of two UTF-16 code units each: 1,025 code units of JSON in 518 characters, dropped.
        let SubjectOf { result, .. } = subject_of(of_path("😀".repeat(507))).await;
        assert_eq!(result.subject, None);
        assert_eq!(codes(&result), [Some("subject_dropped".to_owned())]);
    }

    #[tokio::test]
    async fn counts_escapes_as_written() {
        // 507 newlines are 1,014 characters of JSON (`\n` each), with the rest 1,025: dropped.
        let SubjectOf { result, .. } = subject_of(of_path("\n".repeat(507))).await;
        assert_eq!(result.subject, None);
        assert_eq!(codes(&result), [Some("subject_dropped".to_owned())]);
    }

    #[tokio::test]
    async fn drops_a_subject_whose_subject_fails_with_a_warning() {
        let SubjectOf { result, reports } =
            subject_of(Arc::new(|_args, _| Err(plain_error("no path")))).await;
        assert_eq!(result.subject, None);
        assert_eq!(
            as_json(&result.diagnostics),
            json!([{
                "severity": "warn",
                "code": "subject_dropped",
                "message": "Tool write's subject() failed: no path",
            }])
        );
        assert_eq!(reports, ["Tool write's subject() failed: no path"]);
    }

    /// The call is unharmed by a dropped subject: its result is the tool's, with the warning.
    fn assert_dropped_unharmed(result: &NestedToolExecutionResult) {
        assert_eq!(result.subject, None);
        assert_eq!(result.structured_output, Some(json!("wrote a.txt")));
        assert!(!result.is_error);
        assert_eq!(codes(result), [Some("subject_dropped".to_owned())]);
    }

    #[tokio::test]
    async fn drops_a_subject_nested_too_deep_to_copy_with_a_warning() {
        let SubjectOf { result, .. } = subject_of(Arc::new(|_args, _| {
            let mut value = json!([]);
            for _ in 0..=pi_durable_rs_js::depth::MAX_DEPTH {
                value = JsonValue::Array(vec![value]);
            }
            Ok(JsonMap::from_iter([("lines".to_owned(), value)]))
        }))
        .await;
        assert_dropped_unharmed(&result);
        assert!(
            result.diagnostics[0]
                .message
                .starts_with("Tool write's subject() failed: "),
            "{}",
            result.diagnostics[0].message
        );
    }

    #[tokio::test]
    async fn drops_a_subject_whose_subject_fails_with_what_is_not_an_error() {
        let SubjectOf { result, .. } =
            subject_of(Arc::new(|_args, _| Err(AbortReason::value(json!({}))))).await;
        assert_dropped_unharmed(&result);
    }

    #[tokio::test]
    async fn has_no_subject_and_no_warning_for_a_tool_without_subject() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            define_tool(registration("plain", wrote())),
            None,
        );
        let results = caller(&setup, vec![("plain", json!({ "path": "a.txt" }))]);
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let first = results.lock()[0].clone();
        assert!(as_json(&first).get("subject").is_none());
        assert!(first.diagnostics.is_empty());
        harness.close(&context()).await.unwrap();
    }
}

mod once_per_settling_attempt {
    use super::*;

    #[tokio::test]
    async fn is_never_asked_again_for_a_stored_result_a_keyed_replay_after_the_commit_reads_it() {
        let (_directory, file) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let reached = deferred::<()>();
        let runs = Arc::new(AtomicUsize::new(0));
        let write = file_tool("write", wrote(), |_| {});
        add_tool(&setup.registry, write.registration.clone(), None);
        let results: Results = Arc::default();
        {
            let (results, runs, reached) = (results.clone(), runs.clone(), reached.clone());
            add_tool(
                &setup.registry,
                batch(
                    execute(move |_args, api, call_context| {
                        let (results, runs, reached) =
                            (results.clone(), runs.clone(), reached.clone());
                        async move {
                            let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                            let result = api
                                .execute_tool(
                                    "write",
                                    json!({ "path": "a.txt" }),
                                    &call_context,
                                    Some(NestedCallOptions {
                                        key: Some("w".to_owned()),
                                        progress: None,
                                        namespace: None,
                                    }),
                                )
                                .await?;
                            results.lock().push(result);
                            if run == 1 {
                                reached.resolve(());
                                return aborted(call_context.abort_signal().unwrap().clone()).await;
                            }
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                    }),
                    |tool| tool.replay = Some(ToolReplay::Safe),
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_sqlite(&file, &setup).await;
        let id = submit(opened.root.as_ref()).await;
        reached.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        let opened = open_sqlite(&file, &setup).await;
        opened.harness.resume().unwrap();
        assert_eq!(settled_by_id(opened.harness.as_ref(), id).await, "done");
        let subjects: Vec<_> = results
            .lock()
            .iter()
            .map(|result| result.subject.clone())
            .collect();
        assert_eq!(subjects, [path("a.txt"), path("a.txt")]);
        assert_eq!(write.subject_calls(), 1);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_asked_again_when_a_crash_cuts_the_attempt_off_between_subject_and_the_commit_one_result_is_stored()
     {
        let (_directory, file) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let reached = deferred::<()>();
        let calls = Arc::new(AtomicUsize::new(0));
        let killed = Arc::new(Killed::default());
        let first: Arc<Mutex<Option<Arc<KillableStorage>>>> = Arc::default();
        // The first attempt's `subject` crashes the process (every later storage call hangs) before its commit.
        let write = {
            let (reached, calls, killed, first) = (
                reached.clone(),
                calls.clone(),
                killed.clone(),
                first.clone(),
            );
            file_tool("write", wrote(), move |tool| {
                tool.subject = Some(Arc::new(move |args, _| {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        first.lock().as_ref().unwrap().kill(&killed);
                        reached.resolve(());
                    }
                    Ok(path_subject(args))
                }));
            })
        };
        add_tool(&setup.registry, write.registration, None);
        let results = caller_with(
            &setup,
            vec![("write", json!({ "path": "a.txt" }))],
            |tool| {
                tool.replay = Some(ToolReplay::Safe);
            },
        );
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_killable(&file, &setup).await.resumed();
        *first.lock() = Some(opened.storage.clone());
        let id = submit(opened.root.as_ref()).await;
        reached.promise.clone().await.unwrap();
        let opened = open_killable(&file, &setup).await.resumed();
        assert_eq!(settled_by_id(opened.harness.as_ref(), id).await, "done");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let results = results.lock().clone();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].subject, path("a.txt"));
        assert_eq!(codes(&results[0]), [Some("interrupted".to_owned())]);
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    #[tokio::test]
    async fn is_asked_again_when_an_abort_wins_before_the_result_s_commit_the_aborted_result_is_the_one_stored()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let reached = deferred::<TaskId>();
        let release = deferred::<()>();
        let write = file_tool("write", wrote(), |_| {});
        add_tool(&setup.registry, write.registration.clone(), None);
        // The nested call's `afterTool` waits: the Session line is taken meanwhile and an abort queued behind it.
        {
            let (reached, release) = (reached.clone(), release.clone());
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    after_tool: Some(Arc::new(move |hook_call, result, api, _context| {
                        let (reached, release) = (reached.clone(), release.clone());
                        async move {
                            if hook_call.parent.is_none() || result.is_error == Some(true) {
                                return Ok(None);
                            }
                            reached.resolve(api.task_id());
                            release.promise.await?;
                            Ok(None)
                        }
                        .boxed()
                    })),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        let results = caller(&setup, vec![("write", json!({ "path": "a.txt" }))]);
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_memory(&setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        let id = reached.promise.clone().await.unwrap();
        let harness = opened.harness.clone();
        // On the Harness's core, which runs one task at a time: the commit holds the line, then the abort queues.
        opened
            .harness
            .run_on_core(move || async move {
                let free = deferred::<()>();
                let holder = {
                    let (release, free) = (release.clone(), free.clone());
                    harness_impl(harness.as_ref()).unwrap().commit(
                        Box::new(move |_tx| {
                            async move {
                                release.resolve(());
                                free.promise.await?;
                                Ok(Box::new(()) as CommitValue)
                            }
                            .boxed()
                        }),
                        &context(),
                        None,
                    )
                };
                pi_durable_rs::session::core_thread::macrotask().await;
                let abort = harness.abort_task(id, &context());
                free.resolve(());
                holder.await.unwrap();
                abort.await.unwrap();
            })
            .await;
        assert_eq!(
            as_json(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        assert_eq!(write.subject_calls(), 2);
        let first = results.lock()[0].clone();
        assert_eq!(first.subject, path("a.txt"));
        assert_eq!(codes(&first), [Some("aborted".to_owned())]);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod at_the_edges_of_its_endings {
    use super::*;

    #[derive(Clone, Copy, PartialEq)]
    enum Ending {
        Abort,
        Wake,
    }

    /// A park the body made after changing its arguments, then `ending`: the subject is the recorded intent.
    async fn keeps_the_recorded_intent_through_a_park(ending: Ending) {
        let (_directory, file) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        rewrite_paths(&setup);
        let now = Arc::new(Mutex::new(1000.0));
        {
            let now = now.clone();
            setup.set_now(move || *now.lock());
        }
        let entered = deferred::<TaskId>();
        let park = {
            let entered = entered.clone();
            file_tool(
                "park",
                execute(move |mut args, api, _context| {
                    let entered = entered.clone();
                    async move {
                        if api.wake().is_some() {
                            return Ok(ToolReturn::Result(text_result(format!(
                                "woke {}",
                                path_arg(&args)
                            ))));
                        }
                        entered.resolve(api.task_id());
                        args["path"] = json!("changed");
                        Ok(ToolReturn::park(ToolPark::Sleep {
                            checkpoint: None,
                            until: Some(api.now()? + HOUR),
                            signals: None,
                        }))
                    }
                }),
                |_| {},
            )
        };
        add_tool(&setup.registry, park.registration.clone(), None);
        let results = caller(&setup, vec![("park", json!({ "path": "intent" }))]);
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_sqlite(&file, &setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        let id = entered.promise.clone().await.unwrap();
        let harness = opened.harness.clone();
        eventually(|| {
            let harness = harness.clone();
            async move {
                let task = harness.get_task(id, &context()).await.unwrap();
                task.is_some_and(|task| as_json(&task.state)["status"] == "sleeping")
            }
            .boxed()
        })
        .await;
        // The stored park holds the recorded intent, not the body's change.
        let task = opened
            .harness
            .get_task(id, &context())
            .await
            .unwrap()
            .unwrap();
        assert_match_object(
            &as_json(&task.state),
            &json!({ "checkpoint": { "phase": "parked", "arguments": { "path": "final/intent" } } }),
        );
        match ending {
            Ending::Abort => {
                opened.harness.abort_task(id, &context()).await.unwrap();
            }
            Ending::Wake => {
                *now.lock() += HOUR + 1.0;
                opened.harness.resume().unwrap();
            }
        }
        assert_eq!(
            as_json(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        assert_eq!(park.subject_calls(), 1);
        let first = results.lock()[0].clone();
        assert_eq!(first.subject, path("final/intent"));
        if ending == Ending::Wake {
            assert_eq!(first.structured_output, Some(json!("woke final/intent")));
        }
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_recorded_intent_through_a_park_the_body_made_after_changing_its_arguments_then_an_abort()
     {
        keeps_the_recorded_intent_through_a_park(Ending::Abort).await;
    }

    #[tokio::test]
    async fn keeps_the_recorded_intent_through_a_park_the_body_made_after_changing_its_arguments_then_a_wake()
     {
        keeps_the_recorded_intent_through_a_park(Ending::Wake).await;
    }

    /// A parked call aborted with `restartLimit` `limit`: `subject` runs unless the attempt skips the hooks.
    async fn asks_the_subject_of_a_parked_call_aborted(limit: f64) {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.settings.lock().restart_limit = Some(limit);
        let entered = deferred::<TaskId>();
        let cancels = Arc::new(AtomicUsize::new(0));
        let park = {
            let (entered, cancels) = (entered.clone(), cancels.clone());
            file_tool(
                "park",
                execute(move |_args, api, _context| {
                    let entered = entered.clone();
                    async move {
                        entered.resolve(api.task_id());
                        Ok(ToolReturn::park(ToolPark::Sleep {
                            checkpoint: None,
                            until: Some(api.now()? + HOUR),
                            signals: None,
                        }))
                    }
                }),
                move |tool| {
                    tool.cancel = Some(Arc::new(move |_args, _api, _context| {
                        cancels.fetch_add(1, Ordering::SeqCst);
                        async { Ok(()) }.boxed()
                    }));
                },
            )
        };
        add_tool(&setup.registry, park.registration.clone(), None);
        let results = caller(&setup, vec![("park", json!({ "path": "a.txt" }))]);
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_memory(&setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        let id = entered.promise.clone().await.unwrap();
        let harness = opened.harness.clone();
        eventually(|| {
            let harness = harness.clone();
            async move {
                let task = harness.get_task(id, &context()).await.unwrap();
                task.is_some_and(|task| as_json(&task.state)["status"] == "sleeping")
            }
            .boxed()
        })
        .await;
        opened.harness.abort_task(id, &context()).await.unwrap();
        assert_eq!(
            as_json(&submission.wait(&context()).await.unwrap())["status"],
            "done"
        );
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
        // At restartLimit 1 the first abort attempt is the last one, which skips the hooks and `subject`.
        let last_attempt = limit == 1.0;
        assert_eq!(park.subject_calls(), if last_attempt { 0 } else { 1 });
        assert_eq!(
            results.lock()[0].subject,
            if last_attempt { None } else { path("a.txt") }
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn asks_the_subject_of_a_parked_call_aborted_with_restart_limit_3() {
        asks_the_subject_of_a_parked_call_aborted(3.0).await;
    }

    #[tokio::test]
    async fn asks_the_subject_of_a_parked_call_aborted_with_restart_limit_1_but_not_on_the_attempt_that_skips_the_hooks()
     {
        asks_the_subject_of_a_parked_call_aborted(1.0).await;
    }

    #[tokio::test]
    async fn keeps_the_subject_of_a_call_that_returned_an_invalid_park() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let park = file_tool(
            "park",
            execute(|_args, _api, _context| async {
                Ok(ToolReturn::park(ToolPark::Sleep {
                    checkpoint: None,
                    until: None,
                    signals: None,
                }))
            }),
            |_| {},
        );
        add_tool(&setup.registry, park.registration.clone(), None);
        let results = caller(&setup, vec![("park", json!({ "path": "a.txt" }))]);
        let harness = run_once(&setup, vec![call("batch", json!({})), done()]).await;
        let first = results.lock()[0].clone();
        assert_eq!(first.subject, path("a.txt"));
        assert_eq!(codes(&first), [Some("invalid_park".to_owned())]);
        assert_eq!(park.subject_calls(), 1);
        harness.close(&context()).await.unwrap();
    }
}

mod stored_results_without_a_subject {
    use super::*;

    #[tokio::test]
    async fn reads_a_stored_nested_result_written_before_subjects_existed_as_one_without() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let (_directory, file) = sqlite_path();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        add_tool(
            &setup.registry,
            file_tool("write", wrote(), |_| {}).registration,
            None,
        );
        let read: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let (gate, reached, read) = (gate.clone(), reached.clone(), read.clone());
            add_tool(
                &setup.registry,
                batch(
                    execute(move |_args, api, call_context| {
                        let (gate, reached, read) = (gate.clone(), reached.clone(), read.clone());
                        async move {
                            let keyed = || {
                                Some(NestedCallOptions {
                                    key: Some("w".to_owned()),
                                    progress: None,
                                    namespace: None,
                                })
                            };
                            let first = api
                                .execute_tool(
                                    "write",
                                    json!({ "path": "a.txt" }),
                                    &call_context,
                                    keyed(),
                                )
                                .await?;
                            if read.lock().is_none() && first.subject.is_some() {
                                reached.resolve(());
                                gate.promise.await?;
                            }
                            let again = api
                                .execute_tool(
                                    "write",
                                    json!({ "path": "a.txt" }),
                                    &call_context,
                                    keyed(),
                                )
                                .await?;
                            *read.lock() = Some(again);
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                    }),
                    |tool| tool.replay = Some(ToolReplay::Safe),
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![call("batch", json!({})), done()]);
        let opened = open_sqlite(&file, &setup).await;
        let id = submit(opened.root.as_ref()).await;
        reached.promise.clone().await.unwrap();
        // The stored result as an earlier version wrote it: no `subject`.
        let parent = harness_commit(opened.harness.as_ref(), |tx| {
            async move {
                let query = TaskQuery {
                    kind: Some(TOOL_TASK.definition.name.clone()),
                    ..TaskQuery::default()
                };
                Ok(tx.scan_tasks(query, 10, None).await?.items[0].id)
            }
            .boxed()
        })
        .await;
        harness_commit(opened.harness.as_ref(), move |tx| {
            async move {
                let member = tx
                    .doc(
                        &NESTED_CALL_DOC.erased(),
                        DocArgs::owned_key(parent, "w"),
                        None,
                    )
                    .await?;
                member
                    .at("result")
                    .and_then(|result| result.delete("subject"))
                    .map_err(AbortReason::error)
            }
            .boxed()
        })
        .await;
        gate.resolve(());
        assert_eq!(settled_by_id(opened.harness.as_ref(), id).await, "done");
        let read = read.lock().clone().expect("the second call ran");
        assert!(as_json(&read).get("subject").is_none());
        opened.harness.close(&context()).await.unwrap();
    }
}
