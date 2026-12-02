//! Port of packages/durable/test/harness-view-run.test.ts at upstream 0b251093e.
//!
//! What a renderer sees of a run through the conversation view: the transcript window and `pi.live`, every change a
//! commit makes, rebuilt from operations alone. This replaced the event stream (`watchEvents`, #11327).
//!
//! Deviations from upstream:
//! - A watch's value is a `ConversationView` struct. Replaying operations works on its JSON form (`Json::from`), and
//!   `JSON.stringify` of both sides is `pi_js::stringify` of their `serde_json::Value`s.
//! - Identity checks (`!==` on a partial or on `run.inputs`) read the views' `pi.live` documents as chord `Json` and
//!   compare with `Json::same`; committed partials are the `Json` of the commits' `pi.live` values.
//! - `toEqual` with `expect.any(Number)` checks that the member is a number and compares the rest.
//! - `drained()` (`setTimeout(0)`) flushes spawned tasks and sleeps one millisecond.
//! - The memory cases measure with a global allocator that counts this thread's bytes, the test's current-thread
//!   runtime, which runs the Harness, the faux provider and the watches: `allocated_bytes` counts every allocation
//!   while it runs, as upstream adds what collections freed to the heap growth, and `heap_in_use` is the bytes
//!   allocated and not freed on this thread, as upstream reads the heap after a full collection. Rust frees at once,
//!   so there is no collection to force. The allocator is the whole `pi_durable_upstream` binary's (one per binary);
//!   outside these cases it only adds to thread-local counters.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chord::context::Context;
use chord::delta::{Json, Op, Seg, apply_immutable};
use chord::watch::{WatchCall, WatchEnd};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxTokenSize, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_thinking, faux_tool_call,
};
use pi_ai::types::{AssistantContent, Message, StopReason};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::{LIVE_DOC, LiveState, SlotStatus};
use pi_durable::harness::types::{
    CommitValue, Conversation, ConversationCreateOptions, ConversationWatch, Harness, OutputChunk,
    OutputRetain, PartialProgressPolicy, PartialRetryPolicy, SubmissionDraft, ToolExecutionResult,
    ToolOutputLimits, ToolRegistration, ToolReturn,
};
use pi_durable::harness::view::{ConversationView, ConversationWindow};
use pi_durable::session::session::ObservedCommit;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::types::{
    CommitChange, ConversationOwnership, DocArgs, DocumentCommitChange, EntryDraft, JsonObject,
    Observer, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, num, obj};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{ChatSetup, OpenedChat, chat_setup, open_chat, text_of, wait_for};
use crate::harness_support::add_tool;
use crate::live_support::{Slot, slots_of, view_history};
use crate::session_support::{ValueCall, assert_match_object, context, flush, on_value};
use crate::task_support::{aborted, deferred};

/// One call of a watch's listener: what a renderer that keeps up gets.
#[derive(Clone)]
struct Frame {
    value: ConversationView,
    ops: Arc<[Op]>,
}

/// A watch started by [`listen`] and what it recorded.
struct Listening {
    watch: ConversationWatch,
    frames: Arc<Mutex<Vec<Frame>>>,
    mismatches: Arc<AtomicUsize>,
}

impl Listening {
    fn mismatches(&self) -> usize {
        self.mismatches.load(Ordering::SeqCst)
    }

    fn frames(&self) -> Vec<Frame> {
        self.frames.lock().clone()
    }
}

/// `JSON.stringify` of a value.
fn stringify(value: &impl serde::Serialize) -> String {
    pi_js::stringify(&serde_json::to_value(value).expect("a JSON value"))
}

/// Start a watch of `conversation` that records every call and, with `check`, checks that its operations turn the value
/// before it into its value. The frames are what a renderer that keeps up gets.
async fn listen(conversation: &dyn Conversation, check: bool) -> Listening {
    let watch = conversation.watch(&context(), None).await.unwrap();
    let frames: Arc<Mutex<Vec<Frame>>> = Arc::default();
    let replayed = Arc::new(Mutex::new(Json::from(watch.value())));
    let mismatches = Arc::new(AtomicUsize::new(0));
    {
        let (frames, mismatches) = (frames.clone(), mismatches.clone());
        watch
            .start(Arc::new(on_value(
                move |call: ValueCall<ConversationView>, _context| {
                    if check {
                        let mut replayed = replayed.lock();
                        *replayed = apply_immutable(&replayed, &call.ops).unwrap();
                        if stringify(&*replayed) != stringify(&call.value) {
                            mismatches.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    frames.lock().push(Frame {
                        value: call.value,
                        ops: call.ops,
                    });
                    async { Ok(()) }
                },
            )))
            .unwrap();
    }
    Listening {
        watch,
        frames,
        mismatches,
    }
}

/// The `pi.live` value of a view, `{}` when absent.
fn live_of(view: &ConversationView) -> LiveState {
    view.docs
        .get("pi.live")
        .map(|live| serde_json::from_value(live.to_value()).expect("pi.live reads as LiveState"))
        .unwrap_or_default()
}

/// `view.docs["pi.live"]` of a view's JSON form.
fn live_json(view: &Json) -> Option<&Json> {
    view.get("docs")?.get("pi.live")
}

/// `live.generation.message`.
fn message_in(live: &Json) -> Option<&Json> {
    live.get("generation")?.get("message")
}

/// `live.run.inputs` of a view.
fn run_inputs(view: &ConversationView) -> Option<&Json> {
    view.docs.get("pi.live")?.get("run")?.get("inputs")
}

async fn drained() {
    flush().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    flush().await;
}

fn faux_options(tokens_per_second: f64, token_size: f64) -> RegisterFauxProviderOptions {
    RegisterFauxProviderOptions {
        tokens_per_second: Some(tokens_per_second),
        token_size: Some(FauxTokenSize {
            min: Some(token_size),
            max: Some(token_size),
        }),
        ..RegisterFauxProviderOptions::default()
    }
}

fn slow() -> ChatSetup {
    chat_setup(faux_options(400.0, 1.0))
}

/// The document changes of an observed commit that carry a value: creations and updates, no retirements.
fn document_values(publication: &ObservedCommit) -> Vec<(String, JsonObject)> {
    let changes: Vec<&DocumentCommitChange> = match publication {
        ObservedCommit::Stored { changes, .. } => changes
            .iter()
            .filter_map(|change| match change {
                CommitChange::Document(document) => Some(document),
                _ => None,
            })
            .collect(),
        ObservedCommit::Memory { changes } => changes.iter().collect(),
    };
    changes
        .into_iter()
        .filter_map(|change| match change {
            DocumentCommitChange::Change { record, value, .. } => {
                Some((record.kind.clone(), value.clone()))
            }
            _ => None,
        })
        .collect()
}

/// `followCommits(harness, listener)`, for as long as the Harness's Session is open.
fn follow_commits(
    harness: &dyn Harness,
    listener: impl Fn(&ObservedCommit) + Send + Sync + 'static,
) {
    let session = harness_impl(harness)
        .expect("a Harness opened by Harness::open")
        .session();
    // Upstream drops the unfollow function too.
    let _unfollow = crate::session_support::follow_commits(session, move |publication, _| {
        listener(publication)
    });
}

/// Committed partials of the Harness's generations, one per commit that has one.
fn partials_of(harness: &dyn Harness) -> Arc<Mutex<Vec<Json>>> {
    let partials: Arc<Mutex<Vec<Json>>> = Arc::default();
    let kept = partials.clone();
    follow_commits(harness, move |publication| {
        for (kind, value) in document_values(publication) {
            let message = value
                .get("generation")
                .and_then(|generation| generation.get("message"));
            if kind == "pi.live"
                && let Some(message) = message
            {
                kept.lock().push(message.clone());
            }
        }
    });
    partials
}

/// The distinct in-flight partials in `views`, in order.
fn partials_in(views: &[ConversationView]) -> Vec<Json> {
    let mut partials: Vec<Json> = Vec::new();
    for view in views {
        let Some(message) = view.docs.get("pi.live").and_then(|live| {
            live.get("generation")
                .and_then(|generation| generation.get("message"))
        }) else {
            continue;
        };
        if !partials.last().is_some_and(|last| last.same(message)) {
            partials.push(message.clone());
        }
    }
    partials
}

/// `textOf()` of a partial in its JSON form.
fn text_of_json(message: &Json) -> Option<String> {
    let message: Message = serde_json::from_value(message.to_value()).expect("a message");
    text_of(Some(&message))
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// `expect(actual).toEqual({ ...expected, [key]: expect.any(Number) })`.
#[track_caller]
fn assert_equal_with_number(actual: &JsonValue, expected: JsonValue, keys: &[&str]) {
    let mut actual = actual.clone();
    let members = actual.as_object_mut().expect("an object");
    for key in keys {
        let value = members.shift_remove(*key);
        assert!(
            value.as_ref().is_some_and(JsonValue::is_number),
            "expected a number at {key}, got {value:?}"
        );
    }
    // `Json` compares numbers as JavaScript does: `0` and `0.0` are the same number.
    assert_eq!(Json::from(actual), Json::from(expected));
}

fn slot_json(slot: &Option<Slot>) -> JsonValue {
    serde_json::to_value(slot.as_ref().expect("a slot")).unwrap()
}

/// A tool of no special options running `execute`.
fn tool(
    name: &str,
    description: &str,
    parameters: JsonValue,
    output_limits: Option<ToolOutputLimits>,
    execute: pi_durable::harness::types::ToolExecute,
) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters,
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits,
        execute,
        cancel: None,
    })
}

fn no_parameters() -> JsonValue {
    obj(Vec::<(String, Property)>::new()).into_value()
}

fn done_result() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult::default()))
}

fn call_message(calls: Vec<(&str, JsonValue, &str)>) -> FauxResponseStep {
    faux_assistant_message(
        calls
            .into_iter()
            .map(|(name, arguments, id)| {
                AssistantContent::ToolCall(faux_tool_call(
                    name,
                    serde_json::from_value(arguments).expect("an arguments object"),
                    FauxToolCallOptions {
                        id: Some(id.to_owned()),
                    },
                ))
            })
            .collect::<Vec<_>>(),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
    .into()
}

fn text_message(text: &str) -> FauxResponseStep {
    faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default()).into()
}

/// A faux step that answers `text` once `release` resolves, or rejects when its request is aborted.
fn held(release: &crate::task_support::Deferred<()>, text: &'static str) -> FauxResponseStep {
    let release = release.promise.clone();
    FauxResponseStep::async_factory(move |_context, options, _state, _model| {
        let release = release.clone();
        let signal = options
            .and_then(|options| options.base.signal.clone())
            .expect("a generation's request has a signal");
        async move {
            futures::select! {
                _ = release.fuse() => {}
                rejected = aborted::<()>(signal).fuse() => {
                    rejected.map_err(|error| Box::new(Rejected(error)) as pi_ai::types::ProviderError)?;
                }
            }
            Ok(faux_assistant_message(
                faux_text(text),
                FauxAssistantMessageOptions::default(),
            ))
        }
    })
}

/// A faux step's rejection with the reason of its aborted signal.
#[derive(Debug)]
struct Rejected(AbortReason);

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for Rejected {}

/// `conversation.commit(change, context)` with no value.
async fn commit(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<(), AbortReason>> + Send + 'static,
) {
    conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await
        .unwrap();
}

/// The task of the conversation's current run, from `pi.live`.
async fn run_task(
    harness: &dyn Harness,
    conversation: &dyn Conversation,
) -> pi_durable::types::TaskId {
    let live = harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(conversation.id()),
            &context(),
        )
        .await
        .unwrap()
        .expect("pi.live");
    let live: LiveState = serde_json::from_value(live.to_value()).unwrap();
    live.run.expect("a run").task_id
}

/// A synchronous observer recording each view and its operations.
struct Recording {
    views: Arc<Mutex<Vec<ConversationView>>>,
    ops: Arc<Mutex<Vec<Arc<[Op]>>>>,
}

impl Observer<ConversationView> for Recording {
    fn advance(
        &self,
        call: WatchCall<ConversationView>,
        _context: &Context,
    ) -> Result<(), AbortReason> {
        if let WatchCall::Value { value, ops, .. } = call {
            self.views.lock().push(value);
            self.ops.lock().push(ops);
        }
        Ok(())
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

mod a_run_as_the_conversation_view_shows_it {
    use super::*;

    #[tokio::test]
    async fn streams_the_answer_as_operations_that_rebuild_every_committed_partial_then_appends_it()
    {
        let setup = slow();
        let text = "streamed answer text ".repeat(20);
        setup.faux.set_responses(vec![text_message(&text)]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let partials = partials_of(harness.as_ref());
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let listening = listen(root.as_ref(), true).await;
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        submission.wait(&context()).await.unwrap();
        drained().await;
        history.detach();
        assert_eq!(listening.mismatches(), 0);
        let states = history.live();
        let views = history.views.lock().clone();
        let partials = partials.lock().clone();
        assert!(partials.len() > 1);
        assert_eq!(
            partials_in(&views)
                .iter()
                .map(text_of_json)
                .collect::<Vec<_>>(),
            partials.iter().map(text_of_json).collect::<Vec<_>>()
        );
        // The run shows from the input's commit until the commit that appends the answer and clears the partial.
        let started = states.iter().position(|state| state.run.is_some()).unwrap();
        assert_equal_with_number(
            &serde_json::to_value(&states[started].run).unwrap(),
            json!({ "inputs": [submission.id()], "turns": 0 }),
            &["taskId", "first"],
        );
        assert_eq!(views[started].entries.last().unwrap().kind, "pi.user");
        let ended = states
            .iter()
            .enumerate()
            .position(|(index, state)| index > started && state.run.is_none())
            .unwrap();
        assert!(states[ended].generation.is_none());
        let answer = views[ended].entries.last().unwrap().model.as_ref().unwrap();
        assert_eq!(text_of(answer.first()).as_deref(), Some(text.as_str()));
        assert_eq!(
            serde_json::to_value(states.last().unwrap()).unwrap(),
            json!({})
        );
        listening.watch.stop().await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn shows_a_tool_call_s_slot_from_pending_through_its_running_output_to_its_result_entry()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let gate = deferred::<()>();
        let promise = gate.promise.clone();
        add_tool(
            &setup.registry,
            tool(
                "print",
                "Prints",
                obj([("n", num().into())]).into_value(),
                None,
                Arc::new(move |_args, api, _context| {
                    let promise = promise.clone();
                    async move {
                        api.output(OutputChunk::Text("one\n"), None)?;
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        api.output(OutputChunk::Text("two\n"), None)?;
                        promise.await?;
                        done_result()
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            call_message(vec![("print", json!({ "n": 1 }), "c1")]),
            text_message("done"),
        ]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        wait_for(
            || {
                slots_of(&history.live(), "c1")
                    .last()
                    .and_then(|slot| slot.as_ref())
                    .and_then(|slot| slot.progress.output.as_deref())
                    == Some("one\ntwo\n")
            },
            None,
        )
        .await;
        gate.resolve(());
        submission.wait(&context()).await.unwrap();
        history.detach();
        let states = history.live();
        let views = history.views.lock().clone();
        let slots = slots_of(&states, "c1");
        let listed = slots.iter().position(Option::is_some).unwrap();
        // Listed pending with the tool-calling answer, in the same commit.
        assert_equal_with_number(
            &slot_json(&slots[listed]),
            json!({ "callId": "c1", "name": "print", "status": "pending" }),
            &["taskId"],
        );
        assert_eq!(views[listed].entries.last().unwrap().kind, "pi.assistant");
        let mut outputs: Vec<String> = Vec::new();
        for slot in slots.iter().flatten() {
            if slot.status() == SlotStatus::Running {
                let output = slot.progress.output.clone().unwrap_or_default();
                if !outputs.contains(&output) {
                    outputs.push(output);
                }
            }
        }
        assert_eq!(outputs, ["", "one\n", "one\ntwo\n"]);
        // Done with its result entry, appended in the same commit.
        let done = slots
            .iter()
            .position(|slot| {
                slot.as_ref()
                    .is_some_and(|slot| slot.status() == SlotStatus::Done)
            })
            .unwrap();
        let entry = views[done].entries.last().unwrap();
        assert_equal_with_number(
            &slot_json(&slots[done]),
            json!({ "callId": "c1", "name": "print", "status": "done", "entry": entry.id }),
            &["taskId"],
        );
        assert_match_object(
            &serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap(),
            &json!({ "role": "toolResult", "toolCallId": "c1" }),
        );
        // The run's two generations, the tool round and the answer, hand the run over.
        let run_tasks: HashSet<_> = states
            .iter()
            .filter_map(|state| state.run.as_ref().map(|run| run.task_id))
            .collect();
        assert_eq!(run_tasks.len(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn shows_queued_inputs_in_the_inbox_a_retry_backoff_and_the_next_run() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let release = deferred::<()>();
        let error = faux_assistant_message(
            Vec::<AssistantContent>::new(),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Error),
                error_message: Some("503 Service Unavailable".to_owned()),
                ..Default::default()
            },
        );
        setup.faux.set_responses(vec![
            held(&release, "first"),
            error.into(),
            text_message("second"),
        ]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(1.0),
            base_delay_ms: Some(1.0),
            max_agent_delay_ms: None,
        });
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let first = root.submit(input("a"), &context()).await.unwrap();
        let follow_up = root.submit(input("f"), &context()).await.unwrap();
        let inbox = |view: &ConversationView| -> Vec<JsonValue> {
            view.docs["pi.inbox"]["items"]
                .to_value()
                .as_array()
                .unwrap()
                .clone()
        };
        let items = inbox(history.views.lock().last().unwrap());
        assert_eq!(items.len(), 1);
        assert_match_object(
            &items[0],
            &json!({ "id": follow_up.id(), "mode": "followUp" }),
        );
        release.resolve(());
        follow_up.wait(&context()).await.unwrap();
        history.detach();
        let states = history.live();
        let views = history.views.lock().clone();
        assert!(states.iter().any(|state| {
            state
                .generation
                .as_ref()
                .and_then(|generation| generation.retry.as_ref())
                .is_some_and(|retry| retry.error == "503 Service Unavailable")
        }));
        let retried = states
            .iter()
            .position(|state| {
                state
                    .generation
                    .as_ref()
                    .is_some_and(|generation| generation.retry.is_some())
            })
            .unwrap();
        assert!(states[retried..].iter().any(|state| {
            state
                .generation
                .as_ref()
                .is_some_and(|generation| generation.attempt == 2.0)
        }));
        let runs: Vec<JsonValue> = views
            .iter()
            .enumerate()
            .filter_map(|(index, view)| {
                let inputs = run_inputs(view)?;
                let previous = index
                    .checked_sub(1)
                    .and_then(|previous| run_inputs(&views[previous]));
                (!previous.is_some_and(|previous| previous.same(inputs))).then(|| inputs.to_value())
            })
            .collect();
        assert_eq!(runs.first(), Some(&json!([first.id()])));
        assert_eq!(runs.last(), Some(&json!([follow_up.id()])));
        assert_eq!(inbox(views.last().unwrap()), Vec::<JsonValue>::new());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rebuilds_every_committed_partial_of_thinking_text_and_tool_call_arguments_from_the_view_s_operations()
     {
        let setup = chat_setup(faux_options(150.0, 1.0));
        let message = faux_assistant_message(
            vec![
                AssistantContent::Thinking(faux_thinking("thinking about it ".repeat(10))),
                AssistantContent::Text(faux_text("some text ".repeat(10))),
                AssistantContent::ToolCall(faux_tool_call(
                    "missing",
                    serde_json::from_value(json!({
                        "path": "a/long/path/".repeat(10),
                        "note": "x".repeat(60),
                    }))
                    .unwrap(),
                    FauxToolCallOptions {
                        id: Some("c1".to_owned()),
                    },
                )),
            ],
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..Default::default()
            },
        );
        setup
            .faux
            .set_responses(vec![message.into(), text_message("done")]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let partials = partials_of(harness.as_ref());
        let views: Arc<Mutex<Vec<ConversationView>>> = Arc::default();
        let ops: Arc<Mutex<Vec<Arc<[Op]>>>> = Arc::default();
        let observation = harness
            .observe_conversation(
                root.id(),
                Arc::new(Recording {
                    views: views.clone(),
                    ops: ops.clone(),
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        observation.detach();
        // Replaying the operations alone, from the observation's value, gives every committed partial.
        let ops = ops.lock().clone();
        let mut replayed = Json::from(observation.value);
        let mut rebuilt: Vec<Json> = Vec::new();
        for batch in &ops {
            replayed = apply_immutable(&replayed, batch).unwrap();
            if let Some(partial) = live_json(&replayed).and_then(message_in)
                && !rebuilt.last().is_some_and(|last| last.same(partial))
            {
                rebuilt.push(partial.clone());
            }
        }
        assert_eq!(replayed, Json::from(views.lock().last().unwrap().clone()));
        let partials = partials.lock().clone();
        assert!(partials.len() > 2);
        let contents = |partials: &[Json]| -> Vec<JsonValue> {
            partials
                .iter()
                .map(|partial| partial.get("content").unwrap().to_value())
                .collect()
        };
        assert_eq!(contents(&rebuilt), contents(&partials));
        // Growing text and thinking travel as appends.
        let appends = ops
            .iter()
            .flat_map(|batch| batch.iter())
            .filter(|op| {
                matches!(op, Op::Append(path, _) if path.get(2) == Some(&Seg::Key("generation".to_owned())))
            })
            .count();
        assert!(appends > 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rebuilds_a_sliding_tail_window_from_output_trims_and_appends() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let gate = deferred::<()>();
        let promise = gate.promise.clone();
        add_tool(
            &setup.registry,
            tool(
                "tail",
                "Prints lines",
                no_parameters(),
                Some(ToolOutputLimits {
                    max_lines: Some(3.0),
                    retain: Some(OutputRetain::Tail),
                    ..ToolOutputLimits::default()
                }),
                Arc::new(move |_args, api, _context| {
                    let promise = promise.clone();
                    async move {
                        for line in 0..6 {
                            api.output(OutputChunk::Text(&format!("line {line}\n")), None)?;
                            tokio::time::sleep(Duration::from_millis(120)).await;
                        }
                        promise.await?;
                        done_result()
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            call_message(vec![("tail", json!({}), "c1")]),
            text_message("done"),
        ]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let outputs: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let outputs = outputs.clone();
            follow_commits(harness.as_ref(), move |publication| {
                for (kind, value) in document_values(publication) {
                    let output = value
                        .get("tools")
                        .and_then(|tools| tools.get(0))
                        .and_then(|slot| slot.get("output"))
                        .and_then(Json::as_str)
                        .map(str::to_owned);
                    let mut outputs = outputs.lock();
                    if kind == "pi.live"
                        && let Some(output) = output
                        && outputs.last() != Some(&output)
                    {
                        outputs.push(output);
                    }
                }
            });
        }
        let listening = listen(root.as_ref(), true).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        wait_for(
            || {
                outputs
                    .lock()
                    .last()
                    .is_some_and(|output| output.ends_with("line 5\n"))
            },
            None,
        )
        .await;
        gate.resolve(());
        submission.wait(&context()).await.unwrap();
        drained().await;
        listening.watch.stop().await;
        assert_eq!(listening.mismatches(), 0);
        let frames = listening.frames();
        let mut shown: Vec<String> = Vec::new();
        for frame in &frames {
            let output = live_of(&frame.value)
                .tools
                .and_then(|tools| tools.into_iter().next())
                .and_then(|slot| slot.progress.output);
            if let Some(output) = output
                && shown.last() != Some(&output)
            {
                shown.push(output);
            }
        }
        assert_eq!(shown, *outputs.lock());
        assert!(
            frames
                .iter()
                .any(|frame| frame.ops.iter().any(|op| matches!(op, Op::Trim(..))))
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_a_run_and_starts_the_queued_follow_up_s_in_one_value() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let release = deferred::<()>();
        setup
            .faux
            .set_responses(vec![held(&release, "first"), text_message("second")]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let input_submission = root.submit(input("a"), &context()).await.unwrap();
        let follow_up = root.submit(input("f"), &context()).await.unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        release.resolve(());
        follow_up.wait(&context()).await.unwrap();
        history.detach();
        let states = history.live();
        let views = history.views.lock().clone();
        let boundary = states
            .iter()
            .position(|state| {
                state
                    .run
                    .as_ref()
                    .and_then(|run| run.inputs.first())
                    .is_some_and(|first| *first == follow_up.id())
            })
            .unwrap();
        assert_eq!(
            states[boundary - 1]
                .run
                .as_ref()
                .map(|run| run.inputs.clone()),
            Some(vec![input_submission.id()])
        );
        let before = &views[boundary - 1];
        let after = &views[boundary];
        let appended: Vec<(String, Option<String>)> = after.entries[before.entries.len()..]
            .iter()
            .map(|entry| {
                (
                    entry.kind.clone(),
                    text_of(entry.model.as_ref().and_then(|model| model.first())),
                )
            })
            .collect();
        assert_eq!(
            appended,
            [
                ("pi.assistant".to_owned(), Some("first".to_owned())),
                ("pi.user".to_owned(), Some("f".to_owned())),
            ]
        );
        assert_eq!(after.docs["pi.inbox"]["items"].to_value(), json!([]));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_a_call_that_never_runs_through_its_own_task_and_a_tool_aborted_with_its_generation()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            tool(
                "wait",
                "Waits until aborted",
                no_parameters(),
                None,
                Arc::new(|_args, _api, call_context| {
                    let signal = call_context.abort_signal().unwrap().clone();
                    async move { aborted::<ToolReturn>(signal).await }.boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call_message(vec![
            ("ghost", json!({}), "c1"),
            ("wait", json!({}), "c2"),
        ])]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        wait_for(
            || {
                slots_of(&history.live(), "c2")
                    .iter()
                    .flatten()
                    .any(|slot| slot.status() == SlotStatus::Running)
            },
            None,
        )
        .await;
        // Aborting the generation aborts its round: the tool ends with its aborted result first (spec §8.5).
        let task_id = run_task(harness.as_ref(), root.as_ref()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        submission.wait(&context()).await.unwrap();
        history.detach();
        let states = history.live();
        let views = history.views.lock().clone();
        // #11043: the call not offered is listed pending with its task in the commit of its calling answer, and its task
        // ends it done with its result entry.
        let ghost = slots_of(&states, "c1");
        let listed = ghost.iter().position(Option::is_some).unwrap();
        assert_match_object(
            &slot_json(&ghost[listed]),
            &json!({ "status": "pending", "unoffered": true }),
        );
        assert!(ghost[listed].as_ref().unwrap().task_id.is_some());
        assert_eq!(views[listed].entries.last().unwrap().kind, "pi.assistant");
        let ended = ghost
            .iter()
            .position(|slot| {
                slot.as_ref()
                    .is_some_and(|slot| slot.status() == SlotStatus::Done)
            })
            .unwrap();
        assert_eq!(
            ghost[ended].as_ref().unwrap().entry,
            Some(views[ended].entries.last().unwrap().id)
        );
        // The aborted tool ends with its result entry, then the run ends without an answer.
        let waiting = slots_of(&states, "c2");
        let done = waiting
            .iter()
            .position(|slot| {
                slot.as_ref()
                    .is_some_and(|slot| slot.status() == SlotStatus::Done)
            })
            .unwrap();
        assert_eq!(
            waiting[done].as_ref().unwrap().entry,
            Some(views[done].entries.last().unwrap().id)
        );
        assert_match_object(
            &serde_json::to_value(&states.last().unwrap().run_failure).unwrap(),
            &json!({ "inputs": [submission.id()], "reason": "aborted" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_steer_in_the_current_run_shows_nothing_for_other_conversations_and_appends_a_reset()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let gate = deferred::<()>();
        let promise = gate.promise.clone();
        add_tool(
            &setup.registry,
            tool(
                "hold",
                "Waits",
                no_parameters(),
                None,
                Arc::new(move |_args, _api, _context| {
                    let promise = promise.clone();
                    async move {
                        promise.await?;
                        done_result()
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            call_message(vec![("hold", json!({}), "c1")]),
            text_message("done"),
        ]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let other = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let input_submission = root.submit(input("a"), &context()).await.unwrap();
        wait_for(
            || {
                slots_of(&history.live(), "c1")
                    .iter()
                    .flatten()
                    .any(|slot| slot.status() == SlotStatus::Running)
            },
            None,
        )
        .await;
        let steer = root
            .submit(
                serde_json::from_value(
                    json!({ "type": "input", "content": "s", "whenBusy": "steer" }),
                )
                .unwrap(),
                &context(),
            )
            .await
            .unwrap();
        let count = history.views.lock().len();
        let other_id = other.id();
        commit(other.as_ref(), move |tx| {
            async move {
                tx.append_entry(other_id, EntryDraft::new("note")).await?;
                Ok(())
            }
            .boxed()
        })
        .await;
        assert_eq!(history.views.lock().len(), count);
        gate.resolve(());
        input_submission.wait(&context()).await.unwrap();
        root.reset(None, &context()).await.unwrap();
        history.detach();
        let states = history.live();
        let views = history.views.lock().clone();
        // One run: the steer joined it.
        let mut runs = Vec::new();
        for state in &states {
            if let Some(first) = state.run.as_ref().and_then(|run| run.inputs.first())
                && !runs.contains(first)
            {
                runs.push(*first);
            }
        }
        assert_eq!(runs, [input_submission.id()]);
        assert!(states.iter().any(|state| {
            state
                .run
                .as_ref()
                .is_some_and(|run| run.inputs.contains(&steer.id()))
        }));
        // The reset is appended in place, with no run.
        assert_eq!(
            views.last().unwrap().entries.last().unwrap().kind,
            "pi.reset"
        );
        assert!(states.last().unwrap().run.is_none());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn converts_the_streamed_partial_into_one_aborted_answer_entry_when_the_run_is_aborted() {
        let setup = chat_setup(faux_options(100.0, 1.0));
        setup
            .faux
            .set_responses(vec![text_message(&"x".repeat(400))]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let submission = root.submit(input("hi"), &context()).await.unwrap();
        wait_for(
            || {
                history.live().iter().any(|state| {
                    state
                        .generation
                        .as_ref()
                        .is_some_and(|generation| generation.message.is_some())
                })
            },
            None,
        )
        .await;
        let task_id = run_task(harness.as_ref(), root.as_ref()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        submission.wait(&context()).await.unwrap();
        history.detach();
        let states = history.live();
        let views = history.views.lock().clone();
        let ended = states
            .iter()
            .enumerate()
            .position(|(index, state)| index > 0 && state.run.is_none())
            .unwrap();
        assert!(
            states[ended - 1]
                .generation
                .as_ref()
                .is_some_and(|generation| generation.message.is_some())
        );
        let appended = &views[ended].entries[views[ended - 1].entries.len()..];
        assert_eq!(
            appended
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.assistant"]
        );
        assert_match_object(
            &serde_json::to_value(&appended[0].model.as_ref().unwrap()[0]).unwrap(),
            &json!({ "role": "assistant", "stopReason": "aborted" }),
        );
        assert_match_object(
            &serde_json::to_value(&states[ended].run_failure).unwrap(),
            &json!({ "reason": "aborted" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn applies_later_operations_to_an_overflow_replacement_that_holds_an_in_flight_partial() {
        let OpenedChat { harness, root } = open_chat(
            Arc::new(MemoryStorage::new()),
            &chat_setup(RegisterFauxProviderOptions::default()),
            Default::default(),
        )
        .await
        .unwrap();
        let partial =
            faux_assistant_message(faux_text("hel"), FauxAssistantMessageOptions::default());
        let watch = root
            .watch(
                &context(),
                Some(ConversationWindow {
                    from: None,
                    min: Some(1.0),
                    max: Some(1.0),
                }),
            )
            .await
            .unwrap();
        let id = root.id();
        let generation =
            Json::from(json!({ "attempt": 1, "message": serde_json::to_value(&partial).unwrap() }));
        commit(root.as_ref(), move |tx| {
            async move {
                let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None).await?;
                live.set("generation", generation)
                    .map_err(AbortReason::error)?;
                Ok(())
            }
            .boxed()
        })
        .await;
        // Past 10,000 pending operations: an append, a splice, and a `before` per commit.
        for _ in 0..3400 {
            commit(root.as_ref(), move |tx| {
                async move {
                    tx.append_entry(id, EntryDraft::new("note")).await?;
                    Ok(())
                }
                .boxed()
            })
            .await;
        }
        let frames: Arc<Mutex<Vec<Frame>>> = Arc::default();
        {
            let frames = frames.clone();
            watch
                .start(Arc::new(on_value(
                    move |call: ValueCall<ConversationView>, _context| {
                        frames.lock().push(Frame {
                            value: call.value,
                            ops: call.ops,
                        });
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        drained().await;
        let first = frames.lock()[0].clone();
        assert_eq!(&*first.ops, [Op::Replace(Json::from(first.value.clone()))]);
        commit(root.as_ref(), move |tx| {
            async move {
                let live = tx.doc(&LIVE_DOC.erased(), DocArgs::owned(id), None).await?;
                let block = live
                    .at("generation")
                    .and_then(|generation| generation.at("message"))
                    .and_then(|message| message.at("content"))
                    .and_then(|content| content.at(0))
                    .map_err(AbortReason::error)?;
                let text = block.get("text").map_err(AbortReason::error)?.unwrap();
                let text = format!("{}lo", text.as_str().unwrap());
                block.set("text", text).map_err(AbortReason::error)?;
                Ok(())
            }
            .boxed()
        })
        .await;
        drained().await;
        let update = frames.lock().last().unwrap().clone();
        let path: Vec<Seg> = vec![
            "docs".into(),
            "pi.live".into(),
            "generation".into(),
            "message".into(),
            "content".into(),
            0.into(),
            "text".into(),
        ];
        assert_eq!(&*update.ops, [Op::Append(path, "lo".to_owned())]);
        let rebuilt = apply_immutable(&Json::from(first.value), &update.ops).unwrap();
        assert_eq!(
            live_json(&rebuilt)
                .and_then(message_in)
                .and_then(|message| message.get("content"))
                .map(Json::to_value),
            Some(json!([{ "type": "text", "text": "hello" }]))
        );
        watch.stop().await;
        harness.close(&context()).await.unwrap();
    }
}

// The bytes this thread allocates, as upstream's V8 heap statistics count them: `ALLOCATED` counts every allocation
// while `COUNTING` is on, `LIVE` what this thread allocated and has not freed.
struct CountingAllocator;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

fn record(allocated: usize, freed: usize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + allocated as isize - freed as isize);
    });
    if allocated > 0 {
        let _ = COUNTING.try_with(|counting| {
            if counting.get() {
                let _ = ALLOCATED.try_with(|total| total.set(total.get() + allocated));
            }
        });
    }
}

// SAFETY: every call goes to `System` unchanged; the counters are const thread locals without destructors, so
// touching them never allocates.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size(), 0);
        // SAFETY: the caller's contract for `alloc` holds for `System.alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size(), 0);
        // SAFETY: as for `alloc`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record(0, layout.size());
        // SAFETY: `ptr` came from `System` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(new_size, layout.size());
        // SAFETY: `ptr` came from `System` with `layout`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Bytes `run` allocates on this thread, counting what it freed again.
async fn allocated_bytes(run: impl std::future::Future<Output = ()>) -> usize {
    ALLOCATED.with(|allocated| allocated.set(0));
    COUNTING.with(|counting| counting.set(true));
    run.await;
    COUNTING.with(|counting| counting.set(false));
    ALLOCATED.with(Cell::get)
}

/// Bytes this thread allocated and has not freed, once pending work ran.
async fn heap_in_use() -> isize {
    for _ in 0..3 {
        drained().await;
    }
    LIVE.with(Cell::get)
}

// #9265
mod streamed_partials {
    use super::*;

    /// Operations on the in-flight message, with their paths relative to it.
    fn on_message(ops: &[Op]) -> Vec<(&'static str, Vec<Seg>)> {
        let message: [Seg; 4] = [
            "docs".into(),
            "pi.live".into(),
            "generation".into(),
            "message".into(),
        ];
        ops.iter()
            .filter_map(|op| {
                let path: &[Seg] = op.path().map_or(&[], Vec::as_slice);
                (path.len() >= message.len() && path[..message.len()] == message)
                    .then(|| (op.verb(), path[message.len()..].to_vec()))
            })
            .collect()
    }

    #[tokio::test]
    async fn streams_a_tool_call_partial_as_appends_at_its_argument_paths() {
        let setup = chat_setup(faux_options(500.0, 1.0));
        setup.settings.lock().progress = Some(PartialProgressPolicy {
            partial_interval_ms: Some(20.0),
            output_interval_ms: Some(100.0),
            persist_within_ms: None,
        });
        let args = json!({ "path": "src/file.ts", "content": "const a = 1;\n".repeat(150) });
        setup.faux.set_responses(vec![
            call_message(vec![("missing", args, "c1")]),
            text_message("done"),
        ]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let partials = partials_of(harness.as_ref());
        let ops: Arc<Mutex<Vec<Arc<[Op]>>>> = Arc::default();
        let observation = harness
            .observe_conversation(
                root.id(),
                Arc::new(Recording {
                    views: Arc::default(),
                    ops: ops.clone(),
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        observation.detach();
        let ops: Vec<Op> = ops
            .lock()
            .iter()
            .flat_map(|batch| batch.iter().cloned())
            .collect();
        let on_message = on_message(&ops);
        let arguments = Seg::Key("arguments".to_owned());
        let argument_appends: Vec<&(&str, Vec<Seg>)> = on_message
            .iter()
            .filter(|(kind, path)| *kind == "a" && path.get(2) == Some(&arguments))
            .collect();
        assert!(argument_appends.len() > 10);
        assert!(argument_appends.iter().all(|(_, path)| {
            matches!(path.last(), Some(Seg::Key(key)) if key == "path" || key == "content")
        }));
        // The call is set whole only when a member appears (at most once per argument); growing strings are appends.
        // With the raw argument text on the block, every commit resent the whole call.
        let block_sets = on_message
            .iter()
            .filter(|(kind, path)| *kind != "a" && path.len() == 2)
            .count();
        assert!(block_sets <= 2);
        // The committed partials carry only the parsed arguments, never the raw argument text.
        for partial in partials.lock().iter() {
            for block in partial.get("content").unwrap().as_array().unwrap() {
                let mut keys: Vec<&str> = block
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect();
                keys.sort_unstable();
                assert_eq!(keys, ["arguments", "id", "name", "type"]);
            }
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn commits_a_growing_text_and_tool_call_at_a_cost_that_follows_the_new_text_not_the_string_lengths()
     {
        struct Measured {
            bytes: usize,
            commits: usize,
        }
        /// Bytes allocated while streaming one answer of `size` characters of text and as much tool-call content.
        async fn stream(size: usize) -> Measured {
            let setup = chat_setup(faux_options(64_000.0, 64.0));
            {
                let mut settings = setup.settings.lock();
                settings.progress = Some(PartialProgressPolicy {
                    partial_interval_ms: Some(1.0),
                    output_interval_ms: Some(100.0),
                    persist_within_ms: None,
                });
                // Keep `pi.live` cached between commits, as the default retention does. Evicted after each use (the
                // suite's evicting run), every commit replays the document's delta chain: a cost of eviction, not of
                // appending.
                settings.document_retention_ms = Some(60_000.0);
            }
            let text = "streamed text with \"quotes\" and \\ escapes\n".repeat(size / 40);
            let message = faux_assistant_message(
                vec![
                    AssistantContent::Text(faux_text(text.clone())),
                    AssistantContent::ToolCall(faux_tool_call(
                        "missing",
                        serde_json::from_value(json!({ "path": "a.ts", "content": text })).unwrap(),
                        FauxToolCallOptions {
                            id: Some("c1".to_owned()),
                        },
                    )),
                ],
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..Default::default()
                },
            );
            setup
                .faux
                .set_responses(vec![message.into(), text_message("done")]);
            let OpenedChat { harness, root } =
                open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                    .await
                    .unwrap();
            let commits = Arc::new(AtomicUsize::new(0));
            {
                let commits = commits.clone();
                follow_commits(harness.as_ref(), move |_| {
                    commits.fetch_add(1, Ordering::SeqCst);
                });
            }
            let bytes = allocated_bytes(async {
                root.submit(input("go"), &context())
                    .await
                    .unwrap()
                    .wait(&context())
                    .await
                    .unwrap();
            })
            .await;
            harness.close(&context()).await.unwrap();
            Measured {
                bytes,
                commits: commits.load(Ordering::SeqCst),
            }
        }
        let small = stream(40_000).await;
        let large = stream(400_000).await;
        assert!(
            large.commits > small.commits * 5,
            "{} commits, then {}",
            small.commits,
            large.commits
        );
        // Per commit, the cost stays flat: comparing the whole strings on every commit made it grow with their length.
        let ratio = (large.bytes as f64 / large.commits as f64)
            / (small.bytes as f64 / small.commits as f64);
        assert!(
            ratio < 2.0,
            "{} bytes in {} commits, then {} bytes in {}",
            small.bytes,
            small.commits,
            large.bytes,
            large.commits
        );
    }

    #[tokio::test]
    async fn keeps_a_watcher_s_memory_proportional_to_a_long_streamed_text_and_tool_call_not_to_their_commits()
     {
        let setup = chat_setup(faux_options(16_000.0, 16.0));
        setup.settings.lock().progress = Some(PartialProgressPolicy {
            partial_interval_ms: Some(1.0),
            output_interval_ms: Some(100.0),
            persist_within_ms: None,
        });
        let line = |index: usize| {
            format!("line {index}: some streamed source text with \"quotes\" and \\ escapes\n")
        };
        let text: String = (0..2_000).map(line).collect();
        let content: String = (0..2_000).map(line).collect();
        let message = faux_assistant_message(
            vec![
                AssistantContent::Text(faux_text(text.clone())),
                AssistantContent::ToolCall(faux_tool_call(
                    "missing",
                    serde_json::from_value(json!({ "path": "a.ts", "content": content })).unwrap(),
                    FauxToolCallOptions {
                        id: Some("c1".to_owned()),
                    },
                )),
            ],
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..Default::default()
            },
        );
        setup
            .faux
            .set_responses(vec![message.into(), text_message("done")]);
        let OpenedChat { harness, root } =
            open_chat(Arc::new(MemoryStorage::new()), &setup, Default::default())
                .await
                .unwrap();
        let listening = listen(root.as_ref(), false).await;
        let before = heap_in_use().await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let shown = |index: usize| -> BoxFuture<'static, usize> {
            let harness = harness.clone();
            let id = root.id();
            async move {
                let live = harness
                    .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
                    .await
                    .unwrap();
                let block = live
                    .as_ref()
                    .and_then(|live| live.get("generation"))
                    .and_then(|generation| generation.get("message"))
                    .and_then(|message| message.get("content"))
                    .and_then(|content| content.get(index))
                    .cloned();
                let Some(block) = block else { return 0 };
                match block.get("type").and_then(Json::as_str) {
                    Some("text") => {
                        pi_js::utf16_len(block.get("text").and_then(Json::as_str).unwrap())
                    }
                    Some("toolCall") => block
                        .get("arguments")
                        .and_then(|arguments| arguments.get("content"))
                        .and_then(Json::as_str)
                        .map_or(0, pi_js::utf16_len),
                    _ => 0,
                }
            }
            .boxed()
        };
        let mut retained: Vec<isize> = Vec::new();
        // Measure while the text, then the tool call, is almost complete: the watcher's view holds the most then.
        let text_length = pi_js::utf16_len(&text) as f64;
        wait_for(
            || {
                shown(0)
                    .map(move |length| length as f64 > text_length * 0.95)
                    .boxed()
            },
            Some(30_000),
        )
        .await;
        retained.push(heap_in_use().await - before);
        let content_length = pi_js::utf16_len(&content) as f64;
        wait_for(
            || {
                shown(1)
                    .map(move |length| length as f64 > content_length * 0.95)
                    .boxed()
            },
            Some(30_000),
        )
        .await;
        retained.push(heap_in_use().await - before);
        submission.wait(&context()).await.unwrap();
        let commits = listening.frames.lock().len();
        assert!(commits > 500, "{commits} frames");
        // The two 140 KB strings, the watcher's recorded frames and the rest of the stream: about 3 MB. Sliced append ops
        // made the watcher's view hold a copy of the text per commit: well over 100 MB.
        for bytes in retained {
            assert!(bytes < 20_000_000, "{bytes} bytes retained");
        }
        listening.watch.stop().await;
        harness.close(&context()).await.unwrap();
    }
}
