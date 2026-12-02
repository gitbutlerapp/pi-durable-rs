//! Port of packages/durable/test/harness-continue.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `open()`'s Proxy is `crate::harness_turn_limit::KillableStorage`: once killed, every storage call hangs. The
//!   killed storages are closed when the test ends ([`Killed`]), as upstream's `afterEach` closes them. Temporary
//!   directories are `tempfile` directories, removed when the test ends.
//! - Upstream's `failure` step is a function that returns the failed message; Rust queues the message itself, which
//!   the faux provider answers with the same way.
//! - `waitFor()` polls in real time (`crate::chat_support::wait_for`); settled submissions and documents are compared
//!   as JSON.
//! - "starts the inputs queued behind a continue with nothing to answer": the Harness's tasks run on the test's
//!   runtime between two awaits, so the continue's run could end before an awaited second submit. The test calls both
//!   submits, and polls once a Harness commit that reads the input's status, before it awaits any of them: all three
//!   are on the Session line in that order before the run commits its end, as upstream's event loop orders them. The
//!   input has request ID `two`, by which the read finds it.
//! - `toBeInstanceOf(ConversationBusy)` checks that the rejection holds pi-durable's `ConversationBusy`.
//! - "answers a run that failed, without a new user message" and "starts the inputs queued behind a continue with
//!   nothing to answer under afterFailedRun continue" run their bodies after the open through `Harness::run_on_core`,
//!   as upstream's run on the Harness's event loop: a caller off the core is only resumed before the core's next step
//!   (PORTING.md, "Runtime"). "places inputs a failed run left queued first, and they join its run" does too, so
//!   `pi.live` is read before the continue's run ends.

use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use chord::context::with_telemetry;
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::FauxResponseStep;
use pi_ai::types::{AssistantMessage, Message};
use pi_durable::entries::{ASSISTANT_ENTRY, USER_ENTRY};
use pi_durable::errors::ConversationBusy;
use pi_durable::harness::agent::configure;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AgentChange, CommitValue, Conversation, Harness, HarnessModels, HarnessOptions,
    HarnessSettingsSource, ModelRef, PartialProgressPolicy, PartialRetryPolicy, RootOptions,
    SubmissionDraft, ToolReturn, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::types::Id as _;
use pi_durable::types::{ConversationOwnership, EntryId, EntryRecord, Session, Storage};
use pi_js::AbortReason;
use pi_telemetry::{
    InMemoryTelemetryContext, RecordedTelemetryLink, RecordedTelemetrySpan, SpanOptions,
    TelemetryContext, TelemetryContextExt,
};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, open_chat, text_of, unanswered, wait_for,
};
use crate::harness_inbox::{
    answer, calls, failure, input, js, json_of, live, open, setup, status, streaming_setup, submit,
    tool, tool_result, wait,
};
use crate::harness_support::add_tool;
use crate::harness_turn_limit::KillableStorage;
use crate::session_support::{assert_match_object, context, tx_change};
use crate::task_support::{aborted, deferred};

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-continue-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

/// Storages of killed Harnesses, never closed by them: closed when the test ends.
#[derive(Default)]
struct Killed(Mutex<Vec<Arc<dyn Storage>>>);

impl Killed {
    async fn close(&self) {
        let storages: Vec<_> = self.0.lock().drain(..).collect();
        for storage in storages {
            let _ = storage.close(&context()).await;
        }
    }
}

/// A chat over killable storage.
struct Killable {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    storage: Arc<KillableStorage>,
}

impl Killable {
    /// Simulate a crash: every later storage call hangs.
    fn kill(&self, killed: &Killed) {
        self.storage.dead.store(true, Ordering::SeqCst);
        killed.0.lock().push(self.storage.inner.clone());
    }
}

/// Open a chat over the SQLite file at `path` and start scheduling; `kill()` simulates a crash.
async fn open_killable(path: &std::path::Path, setup: &ChatSetup) -> Killable {
    let inner: Arc<dyn Storage> = Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .unwrap(),
    );
    let storage = Arc::new(KillableStorage {
        inner,
        dead: Default::default(),
    });
    let opened = open_chat(storage.clone(), setup, OpenChatOptions::default())
        .await
        .unwrap();
    opened.harness.resume().unwrap();
    Killable {
        harness: opened.harness,
        root: opened.root,
        storage,
    }
}

fn failed() -> AssistantMessage {
    failure("Invalid request")
}

type Seen = Arc<Mutex<Vec<Vec<&'static str>>>>;

fn role(message: &Message) -> &'static str {
    crate::harness_inbox::role(message)
}

/// A response step that records the roles of the context it was asked with, then answers `text`.
fn answering(text: &str, seen: &Seen) -> FauxResponseStep {
    let (seen, reply) = (seen.clone(), answer(text));
    FauxResponseStep::factory(move |request, _options, _state, _model| {
        seen.lock()
            .push(request.messages.iter().map(role).collect());
        Ok(reply.clone())
    })
}

/// The roles of the newest request.
fn last_request(seen: &Seen) -> Vec<&'static str> {
    seen.lock().last().cloned().expect("a request")
}

async fn answer_text(root: &dyn Conversation, settled: &JsonValue) -> Option<String> {
    if settled["status"] != "done" || settled["type"] == "write" {
        panic!("Unexpected {}", settled["status"]);
    }
    let answer: EntryId = serde_json::from_value(settled["answer"].clone()).unwrap();
    let value = root
        .commit(
            Box::new(move |tx| {
                async move {
                    let entry = tx
                        .entry(answer)
                        .await?
                        .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)));
                    Ok(Box::new(entry) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
    let entry = downcast_commit::<Option<EntryRecord>>(value).unwrap();
    text_of(
        entry
            .as_ref()
            .and_then(|entry| entry.model.as_ref())
            .and_then(|model| model.first()),
    )
}

async fn user_entries(root: &dyn Conversation) -> usize {
    all_entries(root, None)
        .await
        .unwrap()
        .iter()
        .filter(|entry| USER_ENTRY.is(Some(entry)))
        .count()
}

fn draft(value: JsonValue) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

fn continue_() -> JsonValue {
    json!({ "type": "continue" })
}

/// `root.submit(draft).wait()` as JSON.
async fn submit_and_wait(root: &dyn Conversation, value: JsonValue) -> JsonValue {
    wait(&submit(root, value).await).await
}

fn is_busy(error: &AbortReason) -> bool {
    error.downcast_ref::<ConversationBusy>().is_some()
}

/// `pi.live.runFailure.reason`.
async fn failure_reason(harness: &dyn Harness, root: &dyn Conversation) -> JsonValue {
    live(harness, root.id())
        .await
        .and_then(|live| live.get("runFailure").cloned())
        .map_or(JsonValue::Null, |failure| failure["reason"].clone())
}

/// `pi.inbox.items`, `None` when the document or its items are absent.
async fn inbox_items(harness: &dyn Harness, root: &dyn Conversation) -> Option<Vec<JsonValue>> {
    harness
        .snapshot(
            &pi_durable::harness::inbox::INBOX_DOC.erased(),
            pi_durable::types::DocArgs::owned(root.id()),
            &context(),
        )
        .await
        .unwrap()
        .and_then(|inbox| js(&inbox.to_value())["items"].as_array().cloned())
}

fn faux_model() -> AgentChange {
    AgentChange {
        model: Some(Some(ModelRef {
            provider: "faux".to_owned(),
            model_id: "faux-1".to_owned(),
        })),
        ..AgentChange::default()
    }
}

mod continue_ {
    use super::*;

    // #11043
    #[tokio::test]
    async fn answers_a_run_that_failed_without_a_new_user_message() {
        let setup = setup();
        let seen = Seen::default();
        setup
            .faux
            .set_responses(vec![failed().into(), answering("recovered", &seen)]);
        let (harness, root) = open(&setup).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the continue's status is read
        // before the core goes on with its run.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                let first = submit(root.as_ref(), input("Analyze this")).await;
                assert_match_object(
                    &wait(&first).await,
                    &json!({ "status": "unanswered", "reason": "model_error" }),
                );
                assert_eq!(
                    failure_reason(harness.as_ref(), root.as_ref()).await,
                    "model_error"
                );

                let resumed = submit(root.as_ref(), continue_()).await;
                assert_eq!(status(&resumed).await["status"], "placed");
                let settled = wait(&resumed).await;
                assert_eq!(settled["type"], "continue");
                assert_eq!(
                    answer_text(root.as_ref(), &settled).await.as_deref(),
                    Some("recovered")
                );
                assert_eq!(last_request(&seen).last(), Some(&"user"));
                // The failed input stays unanswered; no user entry was added.
                assert_match_object(&status(&first).await, &json!({ "status": "unanswered" }));
                assert_eq!(user_entries(root.as_ref()).await, 1);
                assert_eq!(
                    live(harness.as_ref(), root.id())
                        .await
                        .and_then(|live| live.get("runFailure").cloned()),
                    None
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    // #11043
    #[tokio::test]
    async fn answers_the_tool_results_of_a_round_aborted_midway() {
        let setup = setup();
        let started = deferred::<()>();
        let start = started.clone();
        add_tool(
            &setup.registry,
            tool(
                "wait",
                "Waits until aborted",
                Arc::new(move |_args, _api, call_context| {
                    start.resolve(());
                    let signal = call_context
                        .abort_signal()
                        .expect("a tool call has a signal")
                        .clone();
                    async move { aborted::<ToolReturn>(signal).await }.boxed()
                }),
            ),
            None,
        );
        let seen = Seen::default();
        setup.faux.set_responses(vec![
            calls(&[("wait", "c1")]).into(),
            answering("after the abort", &seen),
        ]);
        let (harness, root) = open(&setup).await;
        let first = submit(root.as_ref(), input("go")).await;
        started.promise.clone().await.unwrap();
        root.abort(&context(), None).await.unwrap();
        assert_match_object(
            &wait(&first).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        let settled = submit_and_wait(root.as_ref(), continue_()).await;
        assert_eq!(
            answer_text(root.as_ref(), &settled).await.as_deref(),
            Some("after the abort")
        );
        assert_eq!(last_request(&seen).last(), Some(&"toolResult"));
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn skips_system_messages_when_deciding_there_is_something_to_answer() {
        let setup = setup();
        let seen = Seen::default();
        setup.faux.set_responses(vec![
            answer("first answer").into(),
            failed().into(),
            answering("resumed", &seen),
        ]);
        let (harness, root) = open(&setup).await;
        let instructions = |text: &str| AgentChange {
            instructions: Some(Some(text.to_owned())),
            ..AgentChange::default()
        };
        root.configure(instructions("Be thorough."), &context())
            .await
            .unwrap();
        submit_and_wait(root.as_ref(), input("one")).await;
        // Changed instructions append a system delta after the next user message, before its request.
        root.configure(instructions("Be brief."), &context())
            .await
            .unwrap();
        let second = submit(root.as_ref(), input("two")).await;
        assert_match_object(
            &wait(&second).await,
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        let roles: Vec<&str> = root
            .context(&context(), None)
            .await
            .unwrap()
            .messages
            .iter()
            .map(role)
            .collect();
        assert_eq!(roles.last(), Some(&"system"));
        let settled = submit_and_wait(root.as_ref(), continue_()).await;
        assert_eq!(
            answer_text(root.as_ref(), &settled).await.as_deref(),
            Some("resumed")
        );
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn is_rejected_while_busy_after_request_id_deduplication() {
        let setup = setup();
        let busy = unanswered();
        setup
            .faux
            .set_responses(vec![failed().into(), busy.step.clone()]);
        let (harness, root) = open(&setup).await;
        submit_and_wait(root.as_ref(), input("go")).await;
        let resumed = submit(
            root.as_ref(),
            json!({ "type": "continue", "requestId": "resume-1" }),
        )
        .await;
        busy.reached.clone().await.unwrap();
        let rejected = root.submit(draft(continue_()), &context()).await;
        assert!(
            rejected.as_ref().is_err_and(is_busy),
            "{:?}",
            rejected.err()
        );
        // The same request ID returns the existing submission instead of rejecting.
        assert_eq!(
            submit(
                root.as_ref(),
                json!({ "type": "continue", "requestId": "resume-1" })
            )
            .await
            .id(),
            resumed.id()
        );
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn ends_without_a_request_when_there_is_nothing_to_answer() {
        let setup = setup();
        setup.faux.set_responses(vec![answer("answered").into()]);
        let (harness, root) = open(&setup).await;
        let empty = submit_and_wait(root.as_ref(), continue_()).await;
        assert_match_object(
            &empty,
            &json!({ "type": "continue", "status": "unanswered", "reason": "nothing_to_answer" }),
        );
        submit_and_wait(root.as_ref(), input("hi")).await;
        let calls = setup.faux.state.lock().call_count;
        // A context ending in an answer has nothing to continue.
        let after = submit_and_wait(root.as_ref(), continue_()).await;
        assert_match_object(
            &after,
            &json!({ "status": "unanswered", "reason": "nothing_to_answer" }),
        );
        assert_eq!(setup.faux.state.lock().call_count, calls);
        assert_eq!(
            failure_reason(harness.as_ref(), root.as_ref()).await,
            "nothing_to_answer"
        );
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn continues_an_answer_with_tool_calls_cut_off_at_its_output_limit_which_ends_in_their_missing_results()
     {
        let setup = setup();
        let seen = Seen::default();
        let cut_off: AssistantMessage = serde_json::from_value({
            let mut message = serde_json::to_value(calls(&[("echo", "c1")])).unwrap();
            let content = message["content"].as_array_mut().unwrap();
            content.insert(0, json!({ "type": "text", "text": "calling" }));
            message["stopReason"] = json!("length");
            message
        })
        .unwrap();
        setup
            .faux
            .set_responses(vec![cut_off.into(), answering("resumed", &seen)]);
        let (harness, root) = open(&setup).await;
        // The run answered: a cut-off answer is an answer, and its calls never ran.
        assert_eq!(
            submit_and_wait(root.as_ref(), input("go")).await["status"],
            "done"
        );
        let settled = submit_and_wait(root.as_ref(), continue_()).await;
        assert_eq!(
            answer_text(root.as_ref(), &settled).await.as_deref(),
            Some("resumed")
        );
        let last = last_request(&seen);
        assert_eq!(last[last.len() - 2..], ["assistant", "toolResult"]);
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn does_not_continue_a_text_answer_cut_off_at_its_output_limit() {
        let setup = setup();
        let cut: AssistantMessage = serde_json::from_value({
            let mut message = serde_json::to_value(answer("cut")).unwrap();
            message["stopReason"] = json!("length");
            message
        })
        .unwrap();
        setup.faux.set_responses(vec![cut.into()]);
        let (harness, root) = open(&setup).await;
        submit_and_wait(root.as_ref(), input("write a lot")).await;
        let settled = submit_and_wait(root.as_ref(), continue_()).await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "nothing_to_answer" }),
        );
        assert_eq!(setup.faux.state.lock().call_count, 1);
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn answers_a_run_interrupted_by_a_host_that_died_while_the_model_answered() {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let first = streaming_setup(20.0);
        first
            .faux
            .set_responses(vec![answer(&"z".repeat(400)).into()]);
        first.settings.lock().progress = Some(PartialProgressPolicy {
            partial_interval_ms: None,
            output_interval_ms: None,
            persist_within_ms: Some(0.0),
        });
        let opened = open_killable(&path, &first).await;
        let id = submit(opened.root.as_ref(), input("hi")).await.id();
        let (harness, root_id) = (opened.harness.clone(), opened.root.id());
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness.clone();
                async move {
                    live(harness.as_ref(), root_id)
                        .await
                        .and_then(|live| live.pointer("/generation/message").cloned())
                        .is_some()
                }
                .boxed()
            },
            None,
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        opened.kill(&killed);

        let setup = setup();
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(false),
            ..PartialRetryPolicy::default()
        });
        let seen = Seen::default();
        setup
            .faux
            .set_responses(vec![answering("after the crash", &seen)]);
        let opened = open_killable(&path, &setup).await;
        let interrupted = json_of(
            &opened
                .harness
                .submission(id, &context())
                .await
                .unwrap()
                .expect("the submission")
                .wait(&context())
                .await
                .unwrap(),
        );
        assert_match_object(
            &interrupted,
            &json!({ "status": "unanswered", "reason": "interrupted" }),
        );
        let settled = submit_and_wait(opened.root.as_ref(), continue_()).await;
        assert_eq!(
            answer_text(opened.root.as_ref(), &settled).await.as_deref(),
            Some("after the crash")
        );
        // The aborted partial is not model context: the request ends in the user message.
        assert_eq!(last_request(&seen).last(), Some(&"user"));
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11043
    #[tokio::test]
    async fn places_a_reset_a_failed_run_kept_and_finds_nothing_to_answer_in_the_context_it_starts()
    {
        let setup = setup();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        let (opened, reach) = (gate.promise.clone(), reached.clone());
        setup
            .faux
            .set_responses(vec![FauxResponseStep::async_factory(
                move |_request, _options, _state, _model| {
                    reach.resolve(());
                    let opened = opened.clone();
                    async move {
                        opened.await.expect("the gate opens");
                        Ok(failed())
                    }
                },
            )]);
        let (harness, root) = open(&setup).await;
        let first = submit(root.as_ref(), input("first")).await;
        reached.promise.clone().await.unwrap();
        root.reset(None, &context()).await.unwrap();
        gate.resolve(());
        assert_match_object(
            &wait(&first).await,
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref())
                .await
                .map(|items| items.len()),
            Some(1)
        );

        let settled = submit_and_wait(root.as_ref(), continue_()).await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "nothing_to_answer" }),
        );
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref())
                .await
                .unwrap_or_default(),
            Vec::<JsonValue>::new()
        );
        let messages = root.context(&context(), None).await.unwrap().messages;
        assert_eq!(
            messages
                .iter()
                .filter(|message| !matches!(message, Message::System(_)))
                .count(),
            0
        );
        assert_eq!(setup.faux.state.lock().call_count, 1);
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn starts_the_inputs_queued_behind_a_continue_with_nothing_to_answer_under_afterfailedrun_continue()
     {
        let setup = setup();
        setup.settings.lock().after_failed_run =
            Some(pi_durable::harness::types::AfterFailedRun::Continue);
        setup.faux.set_responses(vec![
            answer("answered").into(),
            answer("second answered").into(),
        ]);
        let (harness, root) = open(&setup).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: the read of the input's status
        // and both submits enter the core before the continue's run commits its end.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                submit_and_wait(root.as_ref(), input("one")).await;
                // Both submits are called before either is awaited, and the read of the input's status is on the Session
                // line before the test yields, so all three come before the continue's run commits its end.
                let resuming = root.submit(draft(continue_()), &context());
                let queuing = root.submit(
                    draft(json!({
                        "type": "input", "content": "two", "whenBusy": "followUp", "requestId": "two",
                    })),
                    &context(),
                );
                let root_id = root.id();
                let reading = harness_impl(harness.as_ref()).expect("a Harness").commit(
                    tx_change(move |tx| {
                        async move {
                            Ok(tx
                                .submission_by_request(root_id, "two")
                                .await?
                                .map(|record| json_of(&record)["status"].clone()))
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                );
                let mut reading = pin!(maybe_done(reading));
                assert!(futures::poll!(reading.as_mut()).is_pending());
                let resumed = resuming.await.unwrap();
                let queued = queuing.await.unwrap();
                reading.as_mut().await;
                assert_eq!(
                    reading.as_mut().take_output().unwrap().unwrap(),
                    Some(json!("queued"))
                );
                assert_match_object(
                    &wait(&resumed).await,
                    &json!({ "status": "unanswered", "reason": "nothing_to_answer" }),
                );
                let settled = wait(&queued).await;
                assert_eq!(
                    answer_text(root.as_ref(), &settled).await.as_deref(),
                    Some("second answered")
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    /// What the `delegate` tool saw.
    #[derive(Default)]
    struct Outcome {
        busy: Option<Result<(), AbortReason>>,
        first: Option<JsonValue>,
        resumed: Option<JsonValue>,
    }

    // #11043
    #[tokio::test]
    async fn is_submitted_by_a_tool_through_the_handle_of_a_conversation_it_owns_and_rejected_there_while_busy()
     {
        let setup = setup();
        let busy = deferred::<()>();
        let release = deferred::<()>();
        let outcome: Arc<Mutex<Outcome>> = Arc::default();
        let (busy_promise, release_tool, outcome_tool) =
            (busy.promise.clone(), release.clone(), outcome.clone());
        add_tool(
            &setup.registry,
            tool(
                "delegate",
                "Delegates",
                Arc::new(move |_args, api, call_context| {
                    let (busy, release, outcome) = (
                        busy_promise.clone(),
                        release_tool.clone(),
                        outcome_tool.clone(),
                    );
                    async move {
                        let task_id = api.task_id();
                        let value = api
                            .commit(
                                Box::new(move |tx| {
                                    async move {
                                        let created = tx
                                            .create_conversation(ConversationOwnership::Task {
                                                task_id,
                                            })
                                            .await?;
                                        configure(tx, created.id, &faux_model()).await?;
                                        Ok(Box::new(created.id) as CommitValue)
                                    }
                                    .boxed()
                                }),
                                &call_context,
                                None,
                            )
                            .await?;
                        let child = downcast_commit::<pi_durable::types::ConversationId>(value)
                            .expect("the child's ID");
                        let handle = api
                            .conversation(child, &call_context)
                            .await?
                            .expect("the child's handle");
                        let first = handle
                            .submit(
                                draft(json!({ "type": "input", "content": "work" })),
                                &call_context,
                            )
                            .await?
                            .wait(&call_context)
                            .await?;
                        outcome.lock().first = Some(json_of(&first)["status"].clone());
                        let resumed = handle.submit(draft(continue_()), &call_context).await?;
                        busy.await?;
                        let rejected = handle
                            .submit(draft(continue_()), &call_context)
                            .await
                            .map(|_| ());
                        outcome.lock().busy = Some(rejected);
                        release.resolve(());
                        let settled = json_of(&resumed.wait(&call_context).await?);
                        outcome.lock().resumed = Some(settled["status"].clone());
                        Ok(ToolReturn::Result(tool_result(json!({
                            "output": [{ "type": "text", "text": settled["status"] }],
                        }))))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        let (reach, released) = (busy.clone(), release.promise.clone());
        setup.faux.set_responses(vec![
            calls(&[("delegate", "c1")]).into(),
            failed().into(),
            FauxResponseStep::async_factory(move |_request, _options, _state, _model| {
                reach.resolve(());
                let released = released.clone();
                async move {
                    released.await.expect("the release");
                    Ok(answer("child recovered"))
                }
            }),
            answer("done").into(),
        ]);
        let (harness, root) = open(&setup).await;
        submit_and_wait(root.as_ref(), input("go")).await;
        let outcome = std::mem::take(&mut *outcome.lock());
        assert_eq!(outcome.first, Some(json!("unanswered")));
        assert_eq!(outcome.resumed, Some(json!("done")));
        let busy = outcome.busy.expect("the busy submit");
        assert!(busy.as_ref().is_err_and(is_busy), "{busy:?}");
        harness.close(&context()).await.unwrap();
    }

    fn span_named<'a>(spans: &'a [RecordedTelemetrySpan], name: &str) -> &'a RecordedTelemetrySpan {
        spans
            .iter()
            .find(|span| span.name == name)
            .unwrap_or_else(|| panic!("a span named {name}"))
    }

    // #11043
    #[tokio::test]
    async fn starts_a_root_trace_linked_to_its_caller_as_an_input_does() {
        let setup = setup();
        let telemetry = InMemoryTelemetryContext::new();
        setup
            .faux
            .set_responses(vec![failed().into(), answer("recovered").into()]);
        let settings = setup.settings.clone();
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: Some(telemetry.clone() as Arc<dyn TelemetryContext>),
                models: HarnessModels::Models(setup.models.clone()),
                identity: None,
                registry: setup.registry.clone(),
                settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                    Some(settings.lock().clone())
                }))),
                env: None,
                conversation_created: None,
                now: None,
                set_timer: None,
                on_wake: None,
                on_report: None,
                read_only: None,
            },
            &context(),
        )
        .await
        .unwrap();
        let root = harness
            .root(
                &context(),
                Some(RootOptions {
                    agent: Some(faux_model()),
                    init: None,
                }),
            )
            .await
            .unwrap();
        submit_and_wait(root.as_ref(), input("go")).await;
        let conversation = root.clone();
        let id = telemetry
            .start_span(SpanOptions::new("caller"), move |caller| async move {
                let call_context = with_telemetry(caller, &context());
                let submitted = async {
                    let resumed = conversation
                        .submit(draft(continue_()), &call_context)
                        .await?;
                    resumed.wait(&call_context).await?;
                    Ok::<_, AbortReason>(resumed.id())
                }
                .await;
                Ok::<_, std::convert::Infallible>(submitted)
            })
            .await
            .unwrap()
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        let recorder = telemetry.clone();
        wait_for(
            move || recorder.get_spans().iter().all(|span| span.settled),
            None,
        )
        .await;
        let spans = telemetry.get_spans();
        let caller = span_named(&spans, "caller");
        let submit_span = spans
            .iter()
            .find(|span| {
                span.name == "pi.durable.submit"
                    && js(&json!(span.attributes))["submission.id"] == json!(id.get())
            })
            .expect("the submission's span");
        assert_match_object(
            &json_of(submit_span),
            &json!({ "parentId": null, "attributes": { "result": "placed" } }),
        );
        assert_eq!(
            submit_span.links,
            vec![RecordedTelemetryLink {
                context: caller.context.clone(),
                attributes: IndexMap::new(),
            }]
        );
        let record = harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission")
            .status(&context())
            .await
            .unwrap();
        assert_eq!(record.trace, Some(submit_span.context.clone()));
        assert!(spans.iter().any(|span| {
            span.name == "pi.durable.phase"
                && span.attributes.get("phase").map(|phase| js(&json!(phase)))
                    == Some(json!("prepare"))
                && span.parent_context.as_ref().map(|parent| json!(parent))
                    == Some(json!(submit_span.context))
        }));
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn places_inputs_a_failed_run_left_queued_first_and_they_join_its_run() {
        let setup = setup();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        let (opened, reach) = (gate.promise.clone(), reached.clone());
        setup.faux.set_responses(vec![
            FauxResponseStep::async_factory(move |_request, _options, _state, _model| {
                reach.resolve(());
                let opened = opened.clone();
                async move {
                    opened.await.expect("the gate opens");
                    Ok(failed())
                }
            }),
            answer("both handled").into(),
        ]);
        let (harness, root) = open(&setup).await;
        // The body runs on the Harness's core, as upstream's runs on its event loop: `pi.live` is read before the core
        // goes on with the continue's run, which the faux provider answers at once.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                submit(root.as_ref(), input("first")).await;
                reached.promise.clone().await.unwrap();
                let queued = submit(
                    root.as_ref(),
                    json!({ "type": "input", "content": "second", "whenBusy": "followUp" }),
                )
                .await;
                gate.resolve(());
                harness.wait_for_idle(&context()).await.unwrap();
                assert_eq!(status(&queued).await["status"], "queued");

                let resumed = submit(root.as_ref(), continue_()).await;
                let live_state = live(harness.as_ref(), root.id()).await.expect("pi.live");
                assert_eq!(
                    live_state["run"]["inputs"],
                    json!([queued.id().get(), resumed.id().get()])
                );
                let (by_queued, by_continue) = (wait(&queued).await, wait(&resumed).await);
                assert_eq!(
                    answer_text(root.as_ref(), &by_continue).await.as_deref(),
                    Some("both handled")
                );
                assert_match_object(
                    &by_queued,
                    &json!({ "status": "done", "answer": by_continue["answer"] }),
                );
                harness.close(&context()).await.unwrap();
            })
            .await;
    }
}
