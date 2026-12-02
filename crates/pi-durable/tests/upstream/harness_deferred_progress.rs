//! Port of packages/durable/test/harness-deferred-progress.test.ts at upstream 0b251093e.
//!
//! Deferred progress commits (`PROGRESS_COMMIT`): the partial answer and tool output reach watches at once and Storage
//! at the next commit that reads or writes `pi.live` or within `settings.progress.persistWithinMs`. Crashes are
//! simulated by failing the Harness: from that moment nothing more reaches Storage, as when the process dies; the
//! reopened Harness resumes from what was stored.
//!
//! Deviations from upstream:
//! - `pi.live` values are read as JSON (`serde_json::Value`), with numbers written as JavaScript writes them ([`js`]).
//! - `(harness as unknown as SessionImpl).fail()` and `followCommits(harness, ...)` use the Session behind the Harness
//!   (`harness_impl(harness).session()`).
//! - The summarization step that waits for its request's abort is `unanswered()` (chat_support.rs): it resolves
//!   `reached` once the request was sent, as upstream's step resolves `summarizing`, and rejects with the signal's
//!   reason.
//! - The replica fed by `observeCommits()` starts as `null` where upstream's starts as `undefined`, for a
//!   conversation whose `pi.live` Storage does not have yet.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use chord::context::Context;
use chord::delta::{Json, apply_immutable};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxDeferredOptions, FauxResponseStep, FauxTokenSize,
    FauxToolCallOptions, RegisterFauxProviderOptions, faux_assistant_message, faux_text,
    faux_tool_call,
};
use pi_ai::types::{Message, StopReason, TextOrImageContent};
use pi_durable::entries::{ASSISTANT_ENTRY, TOOL_RESULT_ENTRY};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::types::{
    CommitValue, Conversation, Harness, OutputChunk, PartialProgressPolicy, PartialRetryPolicy,
    SubmissionDraft, ToolExecutionResult, ToolRegistration, ToolReplay, ToolReturn,
    downcast_commit,
};
use pi_durable::session::session::ObservedCommit;
use pi_durable::types::{
    CommitChange, CommitObserver, CommitPublication, ConversationId, DocArgs, DocumentAddress,
    DocumentCommitChange, DocumentPoint, DocumentScope, EntryRecord, Session, Storage,
    StorageWrite, SubmissionId, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of, wait_for,
};
use crate::harness_support::{add_task, add_tool};
use crate::session_support::{ControlledStorage, context, follow_commits, plain_error};
use crate::task_support::{Deferred, aborted, deferred};

/// `value` with its numbers as JavaScript writes them, so `1000.0` equals `1000`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(value)).unwrap()
}

/// A slow stream: 4 characters 80 times a second.
fn slow_setup(persist_within_ms: f64) -> ChatSetup {
    let setup = chat_setup(RegisterFauxProviderOptions {
        tokens_per_second: Some(80.0),
        token_size: Some(FauxTokenSize {
            min: Some(4.0),
            max: Some(4.0),
        }),
        ..Default::default()
    });
    set_persist_within(&setup, persist_within_ms);
    // A request a crash interrupted is a failed attempt (#11139): retry at once.
    setup.settings.lock().retry = Some(PartialRetryPolicy {
        enabled: Some(true),
        max_retries: Some(5.0),
        base_delay_ms: Some(1.0),
        ..Default::default()
    });
    setup
}

/// `setup.settings.progress = { persistWithinMs }`.
fn set_persist_within(setup: &ChatSetup, persist_within_ms: f64) {
    setup.settings.lock().progress = Some(PartialProgressPolicy {
        persist_within_ms: Some(persist_within_ms),
        ..Default::default()
    });
}

fn long() -> String {
    "streamed ".repeat(400)
}

fn answer(text: &str) -> FauxResponseStep {
    faux_assistant_message(text, FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

/// The partial text of every `pi.live` revision memory adopted, the last one last.
type Memory = Arc<Mutex<Vec<String>>>;

/// What [`open`] opened.
struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    memory: Memory,
}

/// Open (or reopen) a Harness over `storage` and let it run tasks.
async fn open(storage: &Arc<ControlledStorage>, setup: &ChatSetup) -> Opened {
    storage.reopen();
    let opened = open_chat(storage.clone(), setup, OpenChatOptions::default())
        .await
        .unwrap();
    opened.harness.resume().unwrap();
    let memory = memory_partials(opened.harness.as_ref());
    Opened {
        harness: opened.harness,
        root: opened.root,
        memory,
    }
}

/// `opened.memory.at(-1)`.
fn last_memory(memory: &Memory) -> Option<String> {
    memory.lock().last().cloned()
}

/// The partial text of every `pi.live` revision memory adopted, the last one last.
fn memory_partials(harness: &dyn Harness) -> Memory {
    let texts: Memory = Arc::default();
    let kept = texts.clone();
    let detach = follow_commits(
        harness_impl(harness).expect("a Harness").session(),
        move |publication, _| {
            let documents: Vec<&DocumentCommitChange> = match publication {
                ObservedCommit::Stored { changes, .. } => changes
                    .iter()
                    .filter_map(|change| match change {
                        CommitChange::Document(document) => Some(document),
                        _ => None,
                    })
                    .collect(),
                ObservedCommit::Memory { changes } => changes.iter().collect(),
            };
            for document in documents {
                let DocumentCommitChange::Change { record, value, .. } = document else {
                    continue;
                };
                if record.kind != LIVE_DOC.definition.kind {
                    continue;
                }
                let value = value.to_value();
                if let Some(message) = value.pointer("/generation/message") {
                    kept.lock()
                        .push(partial_text(Some(message)).unwrap_or_default());
                }
            }
        },
    );
    // Upstream never detaches: the follower lives as long as the Session.
    std::mem::forget(detach);
    texts
}

/// Fail the Harness now: nothing more is stored, held changes are lost with it.
async fn crash(harness: &dyn Harness) {
    harness_impl(harness).expect("a Harness").session().fail(
        plain_error("crash"),
        None,
        None,
        None,
    );
    harness.closed().await;
}

/// `pi.live` as Storage has it, read past the Session, also after a crash closed it.
async fn stored_live(
    storage: &ControlledStorage,
    conversation_id: ConversationId,
) -> Option<JsonValue> {
    storage.reopen();
    let address = DocumentAddress {
        kind: LIVE_DOC.definition.kind.clone(),
        scope: DocumentScope::Conversation { conversation_id },
        key: None,
    };
    let record = storage
        .find_document(&address, DocumentPoint::Current, &context())
        .await
        .unwrap()?;
    storage
        .document(record.id, DocumentPoint::Current, &context())
        .await
        .unwrap()
        .map(|document| js(&document.value.to_value()))
}

/// The text of a partial message's first text block.
fn partial_text(message: Option<&JsonValue>) -> Option<String> {
    let block = message?
        .get("content")?
        .as_array()?
        .iter()
        .find(|candidate| candidate["type"] == "text")?;
    block["text"].as_str().map(str::to_owned)
}

fn stored_text(live: Option<&JsonValue>) -> Option<String> {
    let message = live?.pointer("/generation/message")?;
    Some(partial_text(Some(message)).unwrap_or_default())
}

/// `storedText(await storedLive(storage, conversationId))`.
async fn stored_text_of(
    storage: &ControlledStorage,
    conversation_id: ConversationId,
) -> Option<String> {
    stored_text(stored_live(storage, conversation_id).await.as_ref())
}

/// Wait until what Storage has of `pi.live` satisfies `check`.
async fn wait_for_stored(
    storage: &Arc<ControlledStorage>,
    conversation_id: ConversationId,
    check: impl Fn(Option<JsonValue>) -> bool + Send + Sync + 'static,
) {
    let check = Arc::new(check);
    let storage = storage.clone();
    wait_for(
        move || -> BoxFuture<'static, bool> {
            let (storage, check) = (storage.clone(), check.clone());
            async move { check(stored_live(&storage, conversation_id).await) }.boxed()
        },
        None,
    )
    .await;
}

/// Assistant entries: their text and stop reason.
fn answers(entries: &[EntryRecord]) -> Vec<JsonValue> {
    entries
        .iter()
        .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)))
        .map(|entry| {
            let message = entry.model.as_ref().unwrap().first().unwrap();
            let stop_reason = match message {
                Message::Assistant(assistant) => serde_json::to_value(assistant.stop_reason).ok(),
                _ => None,
            };
            json!({ "text": text_of(Some(message)), "stopReason": stop_reason })
        })
        .collect()
}

fn answer_json(text: &str, stop_reason: &str) -> JsonValue {
    json!({ "text": text, "stopReason": stop_reason })
}

/// `(await (await harness.submission(id))!.wait()).status`, and the whole settlement.
async fn settle(harness: &dyn Harness, id: SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission");
    serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap()
}

async fn live_snapshot(harness: &dyn Harness, id: ConversationId) -> Option<JsonValue> {
    harness
        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
        .await
        .unwrap()
        .map(|value| js(&value.to_value()))
}

/// A Harness commit, its value taken back as `T`.
async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
        .unwrap()
}

/// A replica fed by `observeCommits()` alone, as a replication feed would be.
struct Replica(Arc<Mutex<Json>>);

impl CommitObserver for Replica {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        for change in &publication.changes {
            if let CommitChange::Document(DocumentCommitChange::Change { record, ops, .. }) = change
                && record.kind == LIVE_DOC.definition.kind
            {
                let mut replica = self.0.lock();
                *replica = apply_immutable(&replica, ops).map_err(AbortReason::error)?;
            }
        }
        Ok(None)
    }

    fn end(&self, _end: chord::watch::WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

mod generation_partials {
    use super::*;

    #[tokio::test]
    async fn hold_partials_in_memory_and_store_them_together_at_most_every_persistwithinms() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(400.0);
        setup.faux.set_responses(vec![answer(&long()[..640])]);
        let Opened {
            harness,
            root,
            memory,
        } = open(&storage, &setup).await;
        let from = storage.commit_count();
        root.submit(input("hi"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let writes_live = storage.commits.lock()[from..]
            .iter()
            .filter(|batch| {
                batch
                    .iter()
                    .any(|write| matches!(write, StorageWrite::DocumentChange { .. }))
            })
            .count();
        // About 2 s of streaming at 100 ms per partial: some 20 partials in memory, a store about every 400 ms.
        let partials = memory.lock().len();
        assert!(partials > 12, "{partials} partials in memory");
        assert!(
            (writes_live as f64) < partials as f64 / 1.5,
            "{writes_live} stores of {partials} partials"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn converts_what_was_stored_into_the_aborted_entry_after_a_crash_and_retries_the_charged_attempt()
     {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(150.0);
        setup.faux.set_responses(vec![answer(&long())]);
        let opened = open(&storage, &setup).await;
        let root_id = opened.root.id();
        // A replica fed by observeCommits() alone, as a replication feed would be.
        let replica = Arc::new(Mutex::new(Json::from(
            stored_live(&storage, root_id)
                .await
                .unwrap_or(JsonValue::Null),
        )));
        let _observation = opened
            .harness
            .observe_commits(Arc::new(Replica(replica.clone())));
        let submission = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        wait_for_stored(&storage, root_id, |live| {
            stored_text(live.as_ref()).map_or(0, |text| text.len()) > 40
        })
        .await;
        let in_memory = last_memory(&opened.memory).unwrap();
        crash(opened.harness.as_ref()).await;
        let stored = stored_text_of(&storage, root_id).await.unwrap();
        // What Storage has is a state memory had, behind it by at most the window, and what the replica has.
        assert!(opened.memory.lock().contains(&stored));
        assert!(in_memory.starts_with(&stored));
        let replicated = js(&replica.lock().to_value());
        assert_eq!(
            replicated,
            stored_live(&storage, root_id)
                .await
                .unwrap_or(JsonValue::Null)
        );

        setup.faux.set_responses(vec![answer("answer")]);
        let opened = open(&storage, &setup).await;
        assert_eq!(
            settle(opened.harness.as_ref(), submission).await["status"],
            "done"
        );
        assert_eq!(
            answers(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            [
                answer_json(&stored, "aborted"),
                answer_json("answer", "stop")
            ]
        );
        assert_eq!(
            live_snapshot(opened.harness.as_ref(), opened.root.id()).await,
            Some(json!({}))
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_no_aborted_entry_for_a_stream_that_crashed_before_its_first_store() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(f64::INFINITY);
        setup.faux.set_responses(vec![answer(&long())]);
        let opened = open(&storage, &setup).await;
        let root_id = opened.root.id();
        let submission = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        let memory = opened.memory.clone();
        wait_for(
            move || last_memory(&memory).map_or(0, |text| text.len()) > 40,
            None,
        )
        .await;
        crash(opened.harness.as_ref()).await;
        // The attempt is presentation, deferred like the partials: none of it was stored.
        assert_eq!(
            stored_live(&storage, root_id)
                .await
                .and_then(|live| live.get("generation").cloned()),
            None
        );
        assert_eq!(stored_text_of(&storage, root_id).await, None);

        setup.faux.set_responses(vec![answer("answer")]);
        let opened = open(&storage, &setup).await;
        assert_eq!(
            settle(opened.harness.as_ref(), submission).await["status"],
            "done"
        );
        assert_eq!(
            answers(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            [answer_json("answer", "stop")]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn converts_a_stored_partial_once_through_two_crashes_before_and_after_the_conversion() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(150.0);
        setup.faux.set_responses(vec![answer(&long())]);
        let opened = open(&storage, &setup).await;
        let root_id = opened.root.id();
        let submission = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        wait_for_stored(&storage, root_id, |live| {
            stored_text(live.as_ref()).map_or(0, |text| text.len()) > 40
        })
        .await;
        crash(opened.harness.as_ref()).await;
        let stored = stored_text_of(&storage, root_id).await.unwrap();

        // Crash again before anything ran: nothing was converted, so nothing is lost or doubled.
        storage.reopen();
        let reopened = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
        crash(reopened.harness.as_ref()).await;
        assert_eq!(
            stored_text_of(&storage, reopened.root.id()).await,
            Some(stored.clone())
        );

        // Crash again while the resend streams: its conversion is stored, its own partials only held.
        set_persist_within(&setup, f64::INFINITY);
        setup.faux.set_responses(vec![answer(&long())]);
        let opened = open(&storage, &setup).await;
        let memory = opened.memory.clone();
        wait_for(
            move || last_memory(&memory).map_or(0, |text| text.len()) > 40,
            None,
        )
        .await;
        crash(opened.harness.as_ref()).await;
        assert_eq!(stored_text_of(&storage, opened.root.id()).await, None);

        setup.faux.set_responses(vec![answer("answer")]);
        let opened = open(&storage, &setup).await;
        assert_eq!(
            settle(opened.harness.as_ref(), submission).await["status"],
            "done"
        );
        assert_eq!(
            answers(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            [
                answer_json(&stored, "aborted"),
                answer_json("answer", "stop")
            ]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_everything_held_at_a_clean_close() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(f64::INFINITY);
        setup.faux.set_responses(vec![answer(&long())]);
        let opened = open(&storage, &setup).await;
        let submission = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        let memory = opened.memory.clone();
        wait_for(
            move || last_memory(&memory).map_or(0, |text| text.len()) > 40,
            None,
        )
        .await;
        opened.harness.close(&context()).await.unwrap();
        let at_close = last_memory(&opened.memory).unwrap();
        assert_eq!(
            stored_text_of(&storage, opened.root.id()).await,
            Some(at_close.clone())
        );

        setup.faux.set_responses(vec![answer("answer")]);
        let opened = open(&storage, &setup).await;
        settle(opened.harness.as_ref(), submission).await;
        assert_eq!(
            answers(&all_entries(opened.root.as_ref(), None).await.unwrap())[0],
            answer_json(&at_close, "aborted")
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_polling_a_deferred_response_after_a_crash() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = chat_setup(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                pending_fetches: None,
                poll_after_ms: Some(60_000.0),
            }),
            ..Default::default()
        });
        let now = Arc::new(Mutex::new(1_000.0));
        let read = now.clone();
        setup.set_now(move || *read.lock());
        setup.faux.set_responses(vec![answer("deferred answer")]);
        let opened = open(&storage, &setup).await;
        setup.settings.lock().stream =
            Some(serde_json::from_value(json!({ "deferred": true })).expect("stream options"));
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        wait_for_stored(&storage, opened.root.id(), |live| {
            live.is_some_and(|live| live.pointer("/generation/deferred").is_some())
        })
        .await;
        crash(opened.harness.as_ref()).await;
        let opened = open(&storage, &setup).await;
        *now.lock() = 61_000.0;
        opened.harness.resume().unwrap();
        let settled = settle(opened.harness.as_ref(), id).await;
        assert!(
            settled["status"] == "done" && settled["type"] == "input",
            "Unexpected {}",
            settled["status"]
        );
        let answer_id = serde_json::from_value(settled["answer"].clone()).unwrap();
        let value = opened
            .root
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move { Ok(Box::new(tx.entry(answer_id).await?) as CommitValue) }.boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let answer = downcast_commit::<Option<EntryRecord>>(value)
            .unwrap()
            .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)));
        assert_eq!(
            text_of(
                answer
                    .as_ref()
                    .and_then(|entry| entry.model.as_ref()?.first())
            ),
            Some("deferred answer".to_owned())
        );
        assert_eq!(setup.faux.state.lock().deferred_fetch_count, 1);
        opened.harness.close(&context()).await.unwrap();
    }
}

mod tool_output {
    use super::*;

    fn tool(
        name: &str,
        replay: ToolReplay,
        execute: pi_durable::harness::types::ToolExecute,
    ) -> ToolRegistration {
        define_tool(ToolRegistration {
            name: name.to_owned(),
            description: name.to_owned(),
            parameters: obj(Vec::<(String, Property)>::new()).into_value(),
            constrained_sampling: None,
            replay: Some(replay),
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

    fn call_work() -> FauxResponseStep {
        faux_assistant_message(
            faux_tool_call(
                "work",
                Default::default(),
                FauxToolCallOptions {
                    id: Some("c1".to_owned()),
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

    /// The state of a [`streaming_tool`].
    struct StreamingState {
        runs: AtomicUsize,
        lines: Mutex<Vec<String>>,
        stall: AtomicBool,
        stalled: Deferred,
    }

    /// A tool that writes a line every 20 ms until its invocation is cancelled on its first run. A later run waits for
    /// cancellation while `stall` is set (`stalled` resolves then), and otherwise writes one line and returns.
    fn streaming_tool(replay: ToolReplay) -> (ToolRegistration, Arc<StreamingState>) {
        let state = Arc::new(StreamingState {
            runs: AtomicUsize::new(0),
            lines: Mutex::new(Vec::new()),
            stall: AtomicBool::new(false),
            stalled: deferred(),
        });
        let kept = state.clone();
        let registration = tool(
            "work",
            replay,
            Arc::new(move |_args, api, call_context| {
                let state = kept.clone();
                async move {
                    let run = state.runs.fetch_add(1, Ordering::SeqCst) + 1;
                    let signal = call_context.abort_signal().unwrap().clone();
                    if run > 1 && state.stall.load(Ordering::SeqCst) {
                        state.stalled.resolve(());
                        return aborted(signal).await;
                    }
                    if run > 1 {
                        api.output(OutputChunk::Text(&format!("rerun {run}\n")), None)?;
                        return Ok(ToolReturn::Result(ToolExecutionResult::default()));
                    }
                    let mut line = 0;
                    while !signal.aborted() {
                        api.output(OutputChunk::Text(&format!("line {line}\n")), None)?;
                        state.lines.lock().push(format!("line {line}\n"));
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        line += 1;
                    }
                    aborted(signal).await
                }
                .boxed()
            }),
        );
        (registration, state)
    }

    fn stored_output_of(live: Option<&JsonValue>) -> Option<String> {
        live?
            .pointer("/tools/0/output")?
            .as_str()
            .map(str::to_owned)
    }

    async fn stored_output(
        storage: &ControlledStorage,
        conversation_id: ConversationId,
    ) -> Option<String> {
        stored_output_of(stored_live(storage, conversation_id).await.as_ref())
    }

    fn results(entries: &[EntryRecord]) -> Vec<String> {
        entries
            .iter()
            .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .map(|entry| {
                let Some(Message::ToolResult(message)) =
                    entry.model.as_ref().and_then(|model| model.first())
                else {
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
            })
            .collect()
    }

    // #11139: a generation's request is charged at once after a crash, so its partials never stream with a count; a
    // replay-safe tool reruns and streams its output with one.
    #[tokio::test]
    async fn never_counts_progress_commits_as_progress_of_a_task_cut_off_again_and_again() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(50.0);
        let runs = Arc::new(AtomicUsize::new(0));
        let counted = runs.clone();
        add_tool(
            &setup.registry,
            tool(
                "work",
                ToolReplay::Safe,
                Arc::new(move |_args, api, call_context| {
                    let run = counted.fetch_add(1, Ordering::SeqCst) + 1;
                    async move {
                        let signal = call_context.abort_signal().unwrap().clone();
                        let mut line = 0;
                        while !signal.aborted() {
                            api.output(
                                OutputChunk::Text(&format!("run {run} line {line}\n")),
                                None,
                            )?;
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            line += 1;
                        }
                        aborted(signal).await
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call_work()]);
        let mut opened = open(&storage, &setup).await;
        opened.root.submit(input("go"), &context()).await.unwrap();
        for crashes in 1..=2u32 {
            // This run stored output of its own, a progress commit, before it was cut off.
            wait_for_stored(&storage, opened.root.id(), move |live| {
                stored_output_of(live.as_ref())
                    .is_some_and(|output| output.starts_with(&format!("run {crashes} ")))
            })
            .await;
            crash(opened.harness.as_ref()).await;
            opened = open(&storage, &setup).await;
            let tools = harness_commit(opened.harness.as_ref(), |tx| {
                async move {
                    Ok(tx
                        .scan_tasks(
                            pi_durable::types::TaskQuery {
                                kind: Some("pi.tool".to_owned()),
                                ..Default::default()
                            },
                            1,
                            None,
                        )
                        .await?
                        .items)
                }
                .boxed()
            })
            .await;
            assert_eq!(tools[0].restarts, Some(crashes));
        }
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn answers_a_tool_without_replay_that_crashed_with_the_output_stored_by_then() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(150.0);
        let (registration, state) = streaming_tool(ToolReplay::Unsafe);
        add_tool(&setup.registry, registration, None);
        setup.faux.set_responses(vec![call_work()]);
        let opened = open(&storage, &setup).await;
        let submission = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        wait_for_stored(&storage, opened.root.id(), |live| {
            stored_output_of(live.as_ref()).map_or(0, |output| output.len()) > 20
        })
        .await;
        crash(opened.harness.as_ref()).await;
        let stored = stored_output(&storage, opened.root.id()).await.unwrap();
        assert!(state.lines.lock().join("").starts_with(&stored));

        setup.faux.set_responses(vec![done()]);
        let opened = open(&storage, &setup).await;
        assert_eq!(
            settle(opened.harness.as_ref(), submission).await["status"],
            "done"
        );
        assert_eq!(state.runs.load(Ordering::SeqCst), 1);
        assert_eq!(
            results(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            [format!(
                "{stored}|<harness>\n[error] Tool work was interrupted and may have partially run\n</harness>"
            )]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reruns_a_replay_safe_tool_after_a_crash_with_its_stored_progress_cleared_also_through_a_second_crash()
     {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(150.0);
        let (registration, state) = streaming_tool(ToolReplay::Safe);
        add_tool(&setup.registry, registration, None);
        setup.faux.set_responses(vec![call_work()]);
        let opened = open(&storage, &setup).await;
        let submission = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        wait_for_stored(&storage, opened.root.id(), |live| {
            stored_output_of(live.as_ref()).map_or(0, |output| output.len()) > 20
        })
        .await;
        crash(opened.harness.as_ref()).await;

        // The rerun's first commit stores the cleared progress; it crashes again before writing any of its own.
        state.stall.store(true, Ordering::SeqCst);
        let opened = open(&storage, &setup).await;
        state.stalled.promise.clone().await.unwrap();
        assert_eq!(stored_output(&storage, opened.root.id()).await, None);
        crash(opened.harness.as_ref()).await;
        assert_eq!(stored_output(&storage, opened.root.id()).await, None);

        state.stall.store(false, Ordering::SeqCst);
        setup.faux.set_responses(vec![done()]);
        let opened = open(&storage, &setup).await;
        assert_eq!(
            settle(opened.harness.as_ref(), submission).await["status"],
            "done"
        );
        assert_eq!(state.runs.load(Ordering::SeqCst), 3);
        assert_eq!(
            results(&all_entries(opened.root.as_ref(), None).await.unwrap()),
            ["rerun 3\n"]
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

mod compaction {
    use super::*;

    use crate::chat_support::unanswered;

    #[tokio::test]
    async fn reruns_a_summarization_cut_off_by_a_crash_from_its_checkpoint() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.settings.lock().compaction = Some(
            serde_json::from_value(json!({
                "enabled": false,
                "reserveTokens": 1000,
                "keepRecentTokens": 150,
                "backgroundTokens": 0,
            }))
            .expect("compaction settings"),
        );
        let summarizing = unanswered();
        let mut responses: Vec<FauxResponseStep> = ["a1", "a2", "a3"]
            .iter()
            .map(|label| answer(&format!("{label} {}", "word ".repeat(100))))
            .collect();
        responses.push(summarizing.step);
        setup.faux.set_responses(responses);
        let opened = open(&storage, &setup).await;
        for label in ["u1", "u2", "u3"] {
            opened
                .root
                .submit(
                    input(&format!("{label} {}", "word ".repeat(100))),
                    &context(),
                )
                .await
                .unwrap()
                .wait(&context())
                .await
                .unwrap();
        }
        let id = opened.root.compact(None, &context()).await.unwrap();
        summarizing.reached.clone().await.unwrap();
        crash(opened.harness.as_ref()).await;

        setup.faux.set_responses(vec![answer("SUMMARY")]);
        let opened = open(&storage, &setup).await;
        let settled = opened.harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            serde_json::to_value(&settled).unwrap()["state"]["outcome"]["status"],
            "completed"
        );
        let root = opened.root.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let root = root.clone();
                async move {
                    all_entries(root.as_ref(), None)
                        .await
                        .unwrap()
                        .iter()
                        .any(|entry| entry.kind == "pi.compaction")
                }
                .boxed()
            },
            None,
        )
        .await;
        assert_eq!(
            live_snapshot(opened.harness.as_ref(), opened.root.id()).await,
            Some(json!({}))
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

mod reading_pi_live_in_a_commit {
    use super::*;

    use indexmap::IndexMap;
    use pi_durable::harness::types::AnyTask;
    use pi_durable::tasks::define_task;
    use pi_durable::types::{
        EntryDraft, PhaseHandler, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
    };

    use crate::task_support::completed;

    #[tokio::test]
    async fn stores_the_held_partial_a_third_party_task_s_commit_read_with_what_it_derived() {
        let storage = Arc::new(ControlledStorage::new());
        let setup = slow_setup(f64::INFINITY);
        let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
            IndexMap::new();
        phases.insert(
            "run".to_owned(),
            Arc::new(|task, runtime, ctx| {
                async move {
                    let conversation_id: ConversationId =
                        serde_json::from_value(task.input["conversationId"].clone())
                            .expect("a conversation id");
                    runtime
                        .commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    let live = tx
                                        .doc(
                                            &LIVE_DOC.erased(),
                                            DocArgs::owned(conversation_id),
                                            None,
                                        )
                                        .await?;
                                    let value =
                                        live.value().map_err(AbortReason::error)?.to_value();
                                    let text = partial_text(value.pointer("/generation/message"))
                                        .unwrap_or_default();
                                    tx.append_entry(
                                        conversation_id,
                                        EntryDraft {
                                            data: Some(json!(text)),
                                            ..EntryDraft::new("test.audit")
                                        },
                                    )
                                    .await?;
                                    Ok(Some(completed(JsonValue::Null)))
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        let audit: Task<JsonValue, JsonValue, JsonValue, ()> = define_task(TaskDefinition {
            name: "test.audit".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
            phases,
            abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
            migrate: None,
            hooks: None,
        })
        .unwrap();
        add_task(&setup.registry, AnyTask::new(audit.clone()), None);
        setup.faux.set_responses(vec![answer(&long())]);
        let opened = open(&storage, &setup).await;
        let submission = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        let memory = opened.memory.clone();
        wait_for(
            move || last_memory(&memory).map_or(0, |text| text.len()) > 40,
            None,
        )
        .await;
        let conversation_id = opened.root.id();
        let audit_id: TaskId = harness_commit(opened.harness.as_ref(), move |tx| {
            async move {
                tx.create_task(
                    &audit,
                    json!({ "conversationId": conversation_id }),
                    TaskOptions {
                        conversation_id: Some(conversation_id),
                        ..TaskOptions::new(TaskOwnership::Conversation)
                    },
                )
                .await
            }
            .boxed()
        })
        .await;
        opened
            .harness
            .wait_for_task(audit_id, &context())
            .await
            .unwrap();
        let derived = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .into_iter()
            .find(|entry| entry.kind == "test.audit")
            .and_then(|entry| entry.data)
            .and_then(|data| data.as_str().map(str::to_owned))
            .unwrap();
        assert!(derived.len() > 40, "{derived:?}");
        // The read stored the partial it saw, in the same storage transaction as the entry.
        let batch = storage
            .commits
            .lock()
            .iter()
            .find(|writes| {
                writes.iter().any(|write| {
                    matches!(write, StorageWrite::Entry { value } if value.kind == "test.audit")
                })
            })
            .cloned()
            .unwrap();
        assert!(
            batch
                .iter()
                .any(|write| matches!(write, StorageWrite::DocumentChange { .. }))
        );
        crash(opened.harness.as_ref()).await;
        assert_eq!(
            stored_text_of(&storage, conversation_id).await,
            Some(derived.clone())
        );

        setup.faux.set_responses(vec![answer("answer")]);
        let opened = open(&storage, &setup).await;
        settle(opened.harness.as_ref(), submission).await;
        assert_eq!(
            answers(&all_entries(opened.root.as_ref(), None).await.unwrap())[0],
            answer_json(&derived, "aborted")
        );
        opened.harness.close(&context()).await.unwrap();
    }
}
