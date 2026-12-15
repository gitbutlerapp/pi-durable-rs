use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs::entries::RESET_ENTRY;
use pi_durable_rs::harness::define::define_tool;
use pi_durable_rs::harness::generation::GENERATION_TASK;
use pi_durable_rs::harness::inbox::INBOX_DOC;
use pi_durable_rs::harness::live::LIVE_DOC;
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    CommitValue, Conversation, ConversationCreateOptions, GenerationHooks, Harness,
    PartialRetryPolicy, QueueMode, Submission, SubmissionAbortResult, SubmissionDraft, ToolExecute,
    ToolExecutionResult, ToolHooks, ToolRegistration, ToolReturn, YieldHookResult, downcast_commit,
};
use pi_durable_rs::harness::usage::{USAGE_DOC, UsageBucket, record_usage};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::types::{
    CheckpointInfo, CommitChange, CommitObserver, CommitPublication, CommitResult, ConversationId,
    ConversationOwnership, ConversationQuery, ConversationRecord, Cursor, DocArgs, DocumentAddress,
    DocumentCommitChange, DocumentContent, DocumentId, DocumentPoint, DocumentQuery,
    DocumentRecord, EntryDraft, EntryId, EntryQuery, EntryRecord, HeadMarker, Page, Seq, Storage,
    StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord,
    TableCommitChange, TaskId, TaskQuery, TaskRecord, Tx,
};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxTokenSize, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{AssistantContent, AssistantMessage, Message, StopReason, Usage};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::Json;
use pi_durable_rs_chord::watch::WatchEnd;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{Property, obj};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, text_of, wait_for,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::session_support::{
    ControlledStorage, assert_match_object, context, document_changes, document_values, flush,
};
use crate::task_support::{Deferred, Promise, aborted, deferred};

/// `value` with its numbers as JavaScript writes them, so `1.0` equals `1`.
pub(crate) fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_durable_rs_js::stringify(value)).unwrap()
}

pub(crate) fn json_of<T: serde::Serialize>(value: &T) -> JsonValue {
    js(&serde_json::to_value(value).unwrap())
}

/// Asserts that `actual` equals `expected`, except that each of `keys` may be any number.
#[track_caller]
pub(crate) fn assert_equal_with_numbers(actual: &JsonValue, expected: &JsonValue, keys: &[&str]) {
    let (mut actual, mut expected) = (js(actual), js(expected));
    for key in keys {
        let value = actual
            .as_object_mut()
            .expect("an object")
            .shift_remove(*key);
        assert!(
            value.as_ref().is_some_and(JsonValue::is_number),
            "expected a number at {key}, got {value:?}"
        );
        expected
            .as_object_mut()
            .expect("an object")
            .shift_remove(*key);
    }
    assert_eq!(actual, expected);
}

pub(crate) fn setup() -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions::default())
}

/// `chatSetup({ tokensPerSecond, tokenSize: { min: 1, max: 1 } })`.
pub(crate) fn streaming_setup(tokens_per_second: f64) -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions {
        tokens_per_second: Some(tokens_per_second),
        token_size: Some(FauxTokenSize {
            min: Some(1.0),
            max: Some(1.0),
        }),
        ..RegisterFauxProviderOptions::default()
    })
}

/// `openChat(new MemoryStorage(), setup)`.
pub(crate) async fn open(setup: &ChatSetup) -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
    open_on(Arc::new(MemoryStorage::new()), setup).await
}

pub(crate) async fn open_on(
    storage: Arc<dyn Storage>,
    setup: &ChatSetup,
) -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
    let opened = open_chat(storage, setup, OpenChatOptions::default())
        .await
        .unwrap();
    (opened.harness, opened.root)
}

/// `await openNodeSqliteStorage(path)`.
pub(crate) async fn sqlite(path: &std::path::Path) -> Arc<dyn Storage> {
    Arc::new(
        open_node_sqlite_storage(path, Default::default())
            .await
            .unwrap(),
    )
}

pub(crate) fn draft(value: JsonValue) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

/// `conversation.submit(draft, context)`.
pub(crate) async fn try_submit(
    conversation: &dyn Conversation,
    value: JsonValue,
) -> Result<Arc<dyn Submission>, AbortReason> {
    conversation.submit(draft(value), &context()).await
}

pub(crate) async fn submit(
    conversation: &dyn Conversation,
    value: JsonValue,
) -> Arc<dyn Submission> {
    try_submit(conversation, value).await.unwrap()
}

/// `{ type: "input", content }`.
pub(crate) fn input(content: &str) -> JsonValue {
    json!({ "type": "input", "content": content })
}

/// `submission.wait(context)` as JSON.
pub(crate) async fn wait(submission: &Arc<dyn Submission>) -> JsonValue {
    json_of(&submission.wait(&context()).await.unwrap())
}

/// `submission.status(context)` as JSON.
pub(crate) async fn status(submission: &Arc<dyn Submission>) -> JsonValue {
    json_of(&submission.status(&context()).await.unwrap())
}

pub(crate) fn answer(text: &str) -> AssistantMessage {
    faux_assistant_message(
        vec![AssistantContent::Text(faux_text(text))],
        FauxAssistantMessageOptions::default(),
    )
}

/// An answer that failed with `error_message`.
pub(crate) fn failure(error_message: &str) -> AssistantMessage {
    faux_assistant_message(
        Vec::<AssistantContent>::new(),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::Error),
            error_message: Some(error_message.to_owned()),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

/// A faux step's rejection with the reason of its aborted signal.
#[derive(Debug)]
pub(crate) struct Rejected(pub AbortReason);

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for Rejected {}

/// What [`gated`] returns.
pub(crate) struct Gated {
    pub step: FauxResponseStep,
    pub reached: Promise<()>,
    gate: Deferred<()>,
}

impl Gated {
    pub(crate) fn release(&self) {
        self.gate.resolve(());
    }

    pub(crate) async fn reached(&self) {
        self.reached.clone().await.unwrap();
    }
}

/// A faux response held until `release` or cancellation; `reached` resolves when the request is sent.
pub(crate) fn gated(message: AssistantMessage) -> Gated {
    let reached = deferred::<()>();
    let gate = deferred::<()>();
    let (reach, release) = (reached.clone(), gate.promise.clone());
    let step = FauxResponseStep::async_factory(move |_request, options, _state, _model| {
        reach.resolve(());
        let release = release.clone();
        let message = message.clone();
        let signal = options
            .and_then(|options| options.base.signal.clone())
            .expect("a generation's request has a signal");
        async move {
            futures::select! {
                _ = release.fuse() => {}
                rejected = aborted::<()>(signal).fuse() => {
                    rejected.map_err(|error| Box::new(Rejected(error)) as pi_durable_rs_ai::types::ProviderError)?;
                }
            }
            Ok(message)
        }
    });
    Gated {
        step,
        reached: reached.promise.clone(),
        gate,
    }
}

pub(crate) fn no_parameters() -> JsonValue {
    obj(Vec::<(String, Property)>::new()).into_value()
}

/// A tool of no special options running `execute`.
pub(crate) fn tool(name: &str, description: &str, execute: ToolExecute) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters: no_parameters(),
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
    })
}

pub(crate) fn tool_result(value: JsonValue) -> ToolExecutionResult {
    serde_json::from_value(value).expect("a tool result")
}

/// Register a `hold` tool whose calls wait for `gate` and then return `result` (`{ output: [] }` by default).
pub(crate) fn hold_tool(setup: &ChatSetup, gate: &Deferred, result: Option<ToolExecutionResult>) {
    let result = result.unwrap_or_else(|| tool_result(json!({ "output": [] })));
    let gate = gate.promise.clone();
    add_tool(
        &setup.registry,
        tool(
            "hold",
            "Waits for the test",
            Arc::new(move |_, _, _| {
                let (gate, result) = (gate.clone(), result.clone());
                async move {
                    gate.await?;
                    Ok(ToolReturn::Result(result))
                }
                .boxed()
            }),
        ),
        None,
    );
}

/// A write that affects model context, so it queues while busy; a data-only write would be appended at once.
fn queued_note(text: &str) -> JsonValue {
    json!({ "kind": "note", "model": [{ "role": "user", "content": text, "timestamp": 0 }] })
}

fn write(entry: JsonValue) -> JsonValue {
    json!({ "type": "write", "entry": entry })
}

pub(crate) type Requests = Arc<Mutex<Vec<Vec<String>>>>;

pub(crate) fn role(message: &Message) -> &'static str {
    match message {
        Message::System(_) => "system",
        Message::User(_) => "user",
        Message::Assistant(_) => "assistant",
        Message::ToolResult(_) => "toolResult",
    }
}

/// `role:text` of each message.
pub(crate) fn roles_and_texts(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .map(|message| {
            format!(
                "{}:{}",
                role(message),
                text_of(Some(message)).unwrap_or_default()
            )
        })
        .collect()
}

/// A faux response that records the request's messages as `role:text` and replies `reply`.
pub(crate) fn request_log(requests: &Requests, reply: AssistantMessage) -> FauxResponseStep {
    let requests = requests.clone();
    FauxResponseStep::factory(move |request, _options, _state, _model| {
        requests.lock().push(roles_and_texts(&request.messages));
        Ok(reply.clone())
    })
}

/// A faux response that records the request's messages as `role:text` and answers `text`.
fn record_request(requests: &Requests, text: &str) -> FauxResponseStep {
    request_log(requests, answer(text))
}

/// `fauxAssistantMessage([fauxToolCall(name, {}, { id }), ...], { stopReason: "toolUse" })`.
pub(crate) fn calls(calls: &[(&str, &str)]) -> AssistantMessage {
    faux_assistant_message(
        calls
            .iter()
            .map(|(name, id)| {
                AssistantContent::ToolCall(faux_tool_call(
                    *name,
                    Default::default(),
                    FauxToolCallOptions {
                        id: Some((*id).to_owned()),
                    },
                ))
            })
            .collect::<Vec<_>>(),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

/// `HOLD`: one call of `hold`.
pub(crate) fn hold() -> FauxResponseStep {
    calls(&[("hold", "c1")]).into()
}

/// Kind and text of each entry, skipping system entries.
fn transcript(entries: &[EntryRecord]) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| entry.kind != "pi.system")
        .map(|entry| {
            let message = entry.model.as_ref().and_then(|model| model.first());
            let text = match message {
                Some(Message::ToolResult(_)) => None,
                message => text_of(message),
            };
            match text {
                None => entry.kind.clone(),
                Some(text) => format!("{}:{text}", entry.kind),
            }
        })
        .collect()
}

pub(crate) async fn entries(conversation: &dyn Conversation) -> Vec<EntryRecord> {
    all_entries(conversation, None).await.unwrap()
}

async fn transcript_of(conversation: &dyn Conversation) -> Vec<String> {
    transcript(&entries(conversation).await)
}

/// The assistant entries, oldest first.
pub(crate) fn answers(entries: &[EntryRecord]) -> Vec<EntryRecord> {
    entries
        .iter()
        .filter(|entry| entry.kind == "pi.assistant")
        .cloned()
        .collect()
}

/// `pi.inbox`'s items as JSON.
pub(crate) async fn inbox_items(harness: &dyn Harness, root: &dyn Conversation) -> Vec<JsonValue> {
    let inbox = harness
        .snapshot(&INBOX_DOC.erased(), DocArgs::owned(root.id()), &context())
        .await
        .unwrap()
        .expect("pi.inbox exists");
    match js(&inbox.to_value())["items"].clone() {
        JsonValue::Array(items) => items,
        other => panic!("pi.inbox items: {other}"),
    }
}

/// `[id, mode]` of each inbox item.
async fn inbox(harness: &dyn Harness, root: &dyn Conversation) -> JsonValue {
    JsonValue::Array(
        inbox_items(harness, root)
            .await
            .into_iter()
            .map(|item| json!([item["id"], item["mode"]]))
            .collect(),
    )
}

/// `pi.live` as JSON.
pub(crate) async fn live(harness: &dyn Harness, conversation: ConversationId) -> Option<JsonValue> {
    harness
        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(conversation), &context())
        .await
        .unwrap()
        .map(|value| js(&value.to_value()))
}

/// Wait until `pi.live` satisfies `check`.
pub(crate) async fn live_until(
    harness: &Arc<dyn Harness>,
    conversation: ConversationId,
    check: fn(&JsonValue) -> bool,
) {
    let harness = harness.clone();
    wait_for(
        move || -> BoxFuture<'static, bool> {
            let harness = harness.clone();
            async move {
                live(harness.as_ref(), conversation)
                    .await
                    .is_some_and(|live| check(&live))
            }
            .boxed()
        },
        None,
    )
    .await;
}

pub(crate) async fn tool_running(harness: &Arc<dyn Harness>, root: &dyn Conversation) {
    live_until(harness, root.id(), |live| {
        live["tools"][0]["status"] == "running"
    })
    .await;
}

/// The run's task ID in `pi.live`.
pub(crate) async fn run_task(harness: &dyn Harness, conversation: ConversationId) -> TaskId {
    let live = live(harness, conversation).await.expect("pi.live");
    serde_json::from_value(live["run"]["taskId"].clone()).expect("a run")
}

/// A commit through a conversation handle, its value taken back as `T`.
pub(crate) async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `root.commit((tx) => tx.appendEntry(root.id, { kind }))`.
pub(crate) async fn append(conversation: &dyn Conversation, kind: &str) -> EntryRecord {
    let (id, kind) = (conversation.id(), kind.to_owned());
    commit(conversation, move |tx| {
        async move { tx.append_entry(id, EntryDraft::new(kind)).await }.boxed()
    })
    .await
    .unwrap()
}

pub(crate) async fn reset(conversation: &dyn Conversation, handoff: Option<&str>) {
    conversation
        .reset(handoff.map(str::to_owned), &context())
        .await
        .unwrap();
}

pub(crate) async fn context_messages(conversation: &dyn Conversation) -> JsonValue {
    json_of(
        &conversation
            .context(&context(), None)
            .await
            .unwrap()
            .messages,
    )
}

pub(crate) fn call_count(setup: &ChatSetup) -> usize {
    setup.faux.state.lock().call_count
}

/// A synchronous `observeCommits()` observer calling `advance` with each publication.
pub(crate) struct Advance<F>(pub F);

impl<F: Fn(&CommitPublication) + Send + Sync> CommitObserver for Advance<F> {
    fn advance(
        &self,
        publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable_rs::types::ObserverAdvance {
        (self.0)(publication);
        Ok(None)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

/// The operations of every `pi.inbox` change with operations, from now on.
fn inbox_ops(harness: &dyn Harness) -> Arc<Mutex<Vec<JsonValue>>> {
    let ops: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
    let kept = ops.clone();
    harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
        for change in document_values(publication) {
            if let DocumentCommitChange::Change { record, ops, .. } = change
                && record.kind == "pi.inbox"
                && !ops.is_empty()
            {
                kept.lock().push(json_of(&ops.to_vec()));
            }
        }
    })));
    ops
}

/// `{ onYield: () => (yields++ === 0 ? { kind: "continue", continue: "more" } : undefined) }`, or always continuing.
fn continue_once(always: bool) -> GenerationHooks {
    let yields = Arc::new(AtomicUsize::new(0));
    GenerationHooks {
        on_yield: Some(Arc::new(move |_, _, _| {
            let first = yields.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                Ok((always || first).then(|| YieldHookResult::Continue {
                    continue_: pi_durable_rs::harness::types::UserInput::Text("more".to_owned()),
                }))
            }
            .boxed()
        })),
        ..GenerationHooks::default()
    }
}

fn spent(value: JsonValue) -> Usage {
    serde_json::from_value(value).expect("a usage")
}

mod inbox {
    use super::*;

    #[tokio::test]
    async fn queues_busy_submissions_and_places_writes_before_user_items_at_the_final_boundary_one_follow_up_per_run()
     {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![
            first.step.clone(),
            answer("second").into(),
            answer("third").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let f1 = submit(root.as_ref(), input("f1")).await;
        let write_ = submit(root.as_ref(), write(queued_note("w"))).await;
        let f2 = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "f2", "whenBusy": "followUp" }),
        )
        .await;
        for submission in [&f1, &write_, &f2] {
            assert_eq!(status(submission).await["status"], "queued");
        }
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([
                [f1.id(), "followUp"],
                [write_.id(), "write"],
                [f2.id(), "followUp"]
            ])
        );
        assert_eq!(transcript_of(root.as_ref()).await, ["pi.user:a"]);

        first.release();
        f2.wait(&context()).await.unwrap();
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant:first",
                "note:w",
                "pi.user:f1",
                "pi.assistant:second",
                "pi.user:f2",
                "pi.assistant:third",
            ]
        );
        let answers = answers(&entries(root.as_ref()).await);
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": answers[0].id }),
        );
        assert_match_object(&status(&write_).await, &json!({ "status": "done" }));
        assert_match_object(
            &status(&f1).await,
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        assert_match_object(
            &status(&f2).await,
            &json!({ "status": "done", "answer": answers[2].id }),
        );
        assert_eq!(inbox(harness.as_ref(), root.as_ref()).await, json!([]));
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn places_every_follow_up_in_one_successor_run_with_followupmode_all() {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("both").into()]);
        let (harness, root) = open(&setup).await;
        setup.settings.lock().follow_up_mode = Some(QueueMode::All);
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let f1 = submit(root.as_ref(), input("f1")).await;
        let f2 = submit(root.as_ref(), input("f2")).await;
        first.release();
        let mut settled = wait(&f2).await;
        settled["id"] = json!(f1.id());
        assert_equal_with_numbers(&status(&f1).await, &settled, &["entry"]);
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant:first",
                "pi.user:f1",
                "pi.user:f2",
                "pi.assistant:both"
            ]
        );
        assert_eq!(call_count(&setup), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reads_queue_modes_when_the_final_boundary_s_commit_runs_on_the_session_line() {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("both").into()]);
        let yielded = deferred::<()>();
        {
            let yielded = yielded.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    on_yield: Some(Arc::new(move |_, _, _| {
                        yielded.resolve(());
                        async { Ok(None) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
                None,
            );
        }
        let storage = Arc::new(ControlledStorage::new());
        let (harness, root) = open_on(storage, &setup).await;
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let f1 = submit(root.as_ref(), input("f1")).await;
        let f2 = submit(root.as_ref(), input("f2")).await;
        // Occupy the line with a commit whose callback waits, let the answer queue its boundary commit behind it, then
        // change the mode.
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let occupying = {
            let (entered, release) = (entered.clone(), release.promise.clone());
            root.commit(
                Box::new(move |_tx| {
                    async move {
                        entered.resolve(());
                        release.await?;
                        Ok(Box::new(()) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
        };
        entered.promise.clone().await.unwrap();
        first.release();
        yielded.promise.clone().await.unwrap();
        flush().await;
        setup.settings.lock().follow_up_mode = Some(QueueMode::All);
        release.resolve(());
        occupying.await.unwrap();
        let mut settled = wait(&f2).await;
        settled["id"] = json!(f1.id());
        assert_equal_with_numbers(&status(&f1).await, &settled, &["entry"]);
        assert_eq!(call_count(&setup), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn adds_steers_to_the_run_at_the_posttools_boundary_and_holds_follow_ups_for_the_final_boundary()
     {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(&setup, &gate, None);
        setup.faux.set_responses(vec![
            hold(),
            answer("after tools").into(),
            answer("follow-up").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let steer = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "s", "whenBusy": "steer" }),
        )
        .await;
        let follow_up = submit(root.as_ref(), input("f")).await;
        gate.resolve(());
        follow_up.wait(&context()).await.unwrap();
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.user:s",
                "pi.assistant:after tools",
                "pi.user:f",
                "pi.assistant:follow-up",
            ]
        );
        let answers = answers(&entries(root.as_ref()).await);
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        assert_match_object(
            &status(&steer).await,
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        assert_match_object(
            &status(&follow_up).await,
            &json!({ "status": "done", "answer": answers[2].id }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_run_at_a_queued_reset_after_tools_and_runs_earlier_follow_ups_in_the_new_context()
     {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(&setup, &gate, None);
        let requests: Requests = Arc::default();
        setup
            .faux
            .set_responses(vec![hold(), record_request(&requests, "fresh")]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let follow_up = submit(root.as_ref(), input("f")).await;
        reset(root.as_ref(), None).await;
        gate.resolve(());
        follow_up.wait(&context()).await.unwrap();
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "unanswered", "reason": "reset" }),
        );
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset",
                "pi.user:f",
                "pi.assistant:fresh",
            ]
        );
        let all = entries(root.as_ref()).await;
        let reset_entry = all
            .iter()
            .find(|entry| RESET_ENTRY.is(Some(entry)))
            .unwrap();
        assert_eq!(reset_entry.head, Some(reset_entry.id));
        // The follow-up's request starts at the reset: the complete system baseline after the cut leads the follow-up.
        assert_eq!(*requests.lock(), vec![vec!["system:", "user:f"]]);
        assert_eq!(call_count(&setup), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn places_a_queued_reset_after_the_answer_at_the_final_boundary() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        reset(root.as_ref(), Some("handoff")).await;
        first.release();
        input_.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        assert_match_object(&status(&input_).await, &json!({ "status": "done" }));
        assert_eq!(
            transcript_of(root.as_ref()).await,
            ["pi.user:a", "pi.assistant:first", "pi.reset:handoff"]
        );
        let messages = context_messages(root.as_ref()).await;
        assert_eq!(messages.as_array().unwrap().len(), 1);
        assert_equal_with_numbers(
            &messages[0],
            &json!({ "role": "user", "content": "handoff" }),
            &["timestamp"],
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resets_an_idle_conversation_at_once_with_or_without_handoff_text() {
        let setup = setup();
        setup.set_now(|| 7.0);
        let (harness, root) = open(&setup).await;
        append(root.as_ref(), "note").await;
        reset(root.as_ref(), None).await;
        let view = root.context(&context(), None).await.unwrap();
        let head = view.head.as_ref().unwrap();
        assert_eq!(head.kind, "pi.reset");
        assert_eq!(head.model, None);
        assert!(view.messages.is_empty());
        reset(root.as_ref(), Some("carry on")).await;
        let view = root.context(&context(), None).await.unwrap();
        let head = view.head.as_ref().unwrap();
        assert_eq!(head.head, Some(head.id));
        assert_eq!(
            json_of(&view.messages),
            json!([{ "role": "user", "content": "carry on", "timestamp": 7 }])
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_queued_head_write_stale_when_it_targets_an_entry_before_the_active_range() {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("second").into()]);
        let (harness, root) = open(&setup).await;
        let old = append(root.as_ref(), "note").await;
        reset(root.as_ref(), None).await;
        let reset_entry = root.context(&context(), None).await.unwrap().head.unwrap();
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let stale = submit(
            root.as_ref(),
            write(json!({ "kind": "summary", "head": old.id })),
        )
        .await;
        let fresh = submit(
            root.as_ref(),
            write(json!({ "kind": "summary", "head": reset_entry.id })),
        )
        .await;
        first.release();
        input_.wait(&context()).await.unwrap();
        assert_match_object(
            &status(&stale).await,
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        assert_match_object(&status(&fresh).await, &json!({ "status": "done" }));
        assert_eq!(inbox(harness.as_ref(), root.as_ref()).await, json!([]));

        // The fresh summary's marker starts the range at the reset: a target inside the range is not stale, even when
        // it is older than the marker itself. A reset placed earlier in the same boundary makes it stale.
        let inside = entries(root.as_ref())
            .await
            .into_iter()
            .find(|entry| entry.kind == "pi.user")
            .unwrap();
        let second = submit(root.as_ref(), input("b")).await;
        let kept = submit(
            root.as_ref(),
            write(json!({ "kind": "summary", "head": inside.id })),
        )
        .await;
        second.wait(&context()).await.unwrap();
        assert_match_object(&status(&kept).await, &json!({ "status": "done" }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn makes_a_head_write_stale_behind_a_reset_placed_earlier_in_the_same_boundary() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let target = entries(root.as_ref()).await.remove(0);
        reset(root.as_ref(), None).await;
        let summary = submit(
            root.as_ref(),
            write(json!({ "kind": "summary", "head": target.id })),
        )
        .await;
        first.release();
        input_.wait(&context()).await.unwrap();
        assert_match_object(
            &status(&summary).await,
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn continues_the_run_in_a_new_context_when_a_tool_requests_a_handoff() {
        let setup = setup();
        let gate = deferred::<()>();
        gate.resolve(());
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(
                json!({ "output": [], "control": { "handoff": "continue here" } }),
            )),
        );
        let requests: Requests = Arc::default();
        setup
            .faux
            .set_responses(vec![hold(), record_request(&requests, "after handoff")]);
        let (harness, root) = open(&setup).await;
        let settled = wait(&submit(root.as_ref(), input("a")).await).await;
        let all = entries(root.as_ref()).await;
        assert_match_object(
            &settled,
            &json!({ "status": "done", "answer": all.last().unwrap().id }),
        );
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:continue here",
                "pi.assistant:after handoff",
            ]
        );
        let reset_entry = all
            .iter()
            .find(|entry| RESET_ENTRY.is(Some(entry)))
            .unwrap();
        assert_eq!(reset_entry.head, Some(reset_entry.id));
        assert_eq!(
            *requests.lock(),
            vec![vec!["system:", "user:continue here"]]
        );
        assert_eq!(call_count(&setup), 2);
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn places_queued_writes_and_steers_after_the_handoff_text_and_adds_the_steers_to_the_continuing_run()
     {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(
                json!({ "output": [], "control": { "handoff": "continue here" } }),
            )),
        );
        let requests: Requests = Arc::default();
        setup
            .faux
            .set_responses(vec![hold(), record_request(&requests, "after handoff")]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let steer = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "s", "whenBusy": "steer" }),
        )
        .await;
        let write_ = submit(root.as_ref(), write(queued_note("w"))).await;
        gate.resolve(());
        input_.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:continue here",
                "note:w",
                "pi.user:s",
                "pi.assistant:after handoff",
            ]
        );
        assert_eq!(
            *requests.lock(),
            vec![vec!["system:", "user:continue here", "user:w", "user:s"]]
        );
        for submission in [&input_, &steer] {
            assert_match_object(
                &status(submission).await,
                &json!({ "status": "done", "answer": all.last().unwrap().id }),
            );
        }
        assert_match_object(&status(&write_).await, &json!({ "status": "done" }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn holds_a_follow_up_queued_across_a_handoff_until_the_continuing_run_s_final_boundary() {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(
                json!({ "output": [], "control": { "handoff": "continue here" } }),
            )),
        );
        let after = gated(answer("after handoff"));
        setup
            .faux
            .set_responses(vec![hold(), after.step.clone(), answer("follow-up").into()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let follow_up = submit(root.as_ref(), input("f")).await;
        gate.resolve(());
        after.reached().await;
        assert_eq!(status(&input_).await["status"], "placed");
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([[follow_up.id(), "followUp"]])
        );
        after.release();
        follow_up.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:continue here",
                "pi.assistant:after handoff",
                "pi.user:f",
                "pi.assistant:follow-up",
            ]
        );
        let answers = answers(&all);
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        assert_match_object(
            &status(&follow_up).await,
            &json!({ "status": "done", "answer": answers[2].id }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_a_handed_off_run_at_a_queued_reset_and_runs_earlier_follow_ups_after_it() {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(
                json!({ "output": [], "control": { "handoff": "continue here" } }),
            )),
        );
        let requests: Requests = Arc::default();
        setup
            .faux
            .set_responses(vec![hold(), record_request(&requests, "fresh")]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let follow_up = submit(root.as_ref(), input("f")).await;
        reset(root.as_ref(), None).await;
        gate.resolve(());
        follow_up.wait(&context()).await.unwrap();
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "unanswered", "reason": "reset" }),
        );
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:continue here",
                "pi.reset",
                "pi.user:f",
                "pi.assistant:fresh",
            ]
        );
        assert_eq!(*requests.lock(), vec![vec!["system:", "user:f"]]);
        assert_eq!(call_count(&setup), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn hands_off_again_in_a_later_round_of_the_same_run() {
        let setup = setup();
        let handoffs = Arc::new(AtomicUsize::new(0));
        add_tool(
            &setup.registry,
            tool(
                "hold",
                "Hands off",
                Arc::new(move |_, _, _| {
                    let handoff = handoffs.fetch_add(1, Ordering::SeqCst) + 1;
                    async move {
                        Ok(ToolReturn::Result(tool_result(
                            json!({ "output": [], "control": { "handoff": format!("h{handoff}") } }),
                        )))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup
            .faux
            .set_responses(vec![hold(), hold(), answer("done").into()]);
        let (harness, root) = open(&setup).await;
        let settled = wait(&submit(root.as_ref(), input("a")).await).await;
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:h1",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:h2",
                "pi.assistant:done",
            ]
        );
        assert_match_object(
            &settled,
            &json!({ "status": "done", "answer": all.last().unwrap().id }),
        );
        let messages = root.context(&context(), None).await.unwrap().messages;
        assert_eq!(
            roles_and_texts(&messages),
            ["system:", "user:h2", "assistant:done"]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn ends_the_run_after_the_handoff_when_the_round_also_terminates() {
        let setup = setup();
        let gate = deferred::<()>();
        gate.resolve(());
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(
                json!({ "output": [], "control": { "handoff": "continue here", "terminate": true } }),
            )),
        );
        setup.faux.set_responses(vec![hold()]);
        let (harness, root) = open(&setup).await;
        let settled = wait(&submit(root.as_ref(), input("a")).await).await;
        let all = entries(root.as_ref()).await;
        let calling = all
            .iter()
            .find(|entry| entry.kind == "pi.assistant")
            .unwrap();
        assert_match_object(&settled, &json!({ "status": "done", "answer": calling.id }));
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.reset:continue here"
            ]
        );
        assert_eq!(call_count(&setup), 1);
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_an_onyield_continuation_when_the_final_boundary_selects_a_follow_up() {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("second").into()]);
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            continue_once(false),
            None,
        );
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let follow_up = submit(root.as_ref(), input("f")).await;
        first.release();
        follow_up.wait(&context()).await.unwrap();
        assert_match_object(&status(&input_).await, &json!({ "status": "done" }));
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant:first",
                "pi.user:f",
                "pi.assistant:second"
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn withdraws_a_queued_submission_and_removes_its_item() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let kept = submit(root.as_ref(), write(queued_note("kept"))).await;
        let withdrawn = submit(root.as_ref(), input("f")).await;
        assert_eq!(
            withdrawn.abort(&context()).await.unwrap(),
            SubmissionAbortResult::Aborted
        );
        assert_match_object(
            &wait(&withdrawn).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([[kept.id(), "write"]])
        );
        first.release();
        input_.wait(&context()).await.unwrap();
        assert_match_object(&status(&kept).await, &json!({ "status": "done" }));
        assert_eq!(call_count(&setup), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_queued_items_after_a_failed_run_until_the_next_submission_places_them_in_order()
    {
        let setup = setup();
        let failing = gated(failure("invalid request"));
        setup.faux.set_responses(vec![
            failing.step.clone(),
            answer("for f").into(),
            answer("for g").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        failing.reached().await;
        let f = submit(root.as_ref(), input("f")).await;
        failing.release();
        assert_match_object(
            &wait(&input_).await,
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(status(&f).await["status"], "queued");
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([[f.id(), "followUp"]])
        );

        // Idle with a queued item: the new input queues behind it, and a final boundary places the older one first.
        let g = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "g", "whenBusy": "reject" }),
        )
        .await;
        g.wait(&context()).await.unwrap();
        assert_match_object(&status(&f).await, &json!({ "status": "done" }));
        let all = transcript_of(root.as_ref()).await;
        assert_eq!(
            all[all.len() - 4..],
            [
                "pi.user:f",
                "pi.assistant:for f",
                "pi.user:g",
                "pi.assistant:for g"
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_queued_submissions_across_reopen_and_settles_them_afterwards() {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-inbox-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![
            first.step.clone(),
            answer("first again").into(),
            answer("f").into(),
        ]);
        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let f = submit(root.as_ref(), input("f")).await.id();
        harness.close(&context()).await.unwrap();

        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        let submission = harness.submission(f, &context()).await.unwrap().unwrap();
        let settled = wait(&submission).await;
        assert_match_object(&settled, &json!({ "status": "done" }));
        let all = transcript_of(root.as_ref()).await;
        assert_eq!(all[all.len() - 2..], ["pi.user:f", "pi.assistant:f"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn commits_inbox_changes_as_positional_chord_operations_and_a_base_when_empty() {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("second").into()]);
        let (harness, root) = open(&setup).await;
        let ops = inbox_ops(harness.as_ref());
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let w1 = submit(root.as_ref(), write(queued_note("w"))).await;
        let f1 = submit(root.as_ref(), input("f1")).await;
        let w2 = submit(root.as_ref(), write(queued_note("w"))).await;
        let f2 = submit(root.as_ref(), input("f2")).await;
        let w3 = submit(root.as_ref(), write(queued_note("w"))).await;
        assert_eq!(
            ops.lock()[..],
            [
                json!([["p", ["items"], 0, 0, [{ "id": w1.id(), "mode": "write", "entry": queued_note("w") }]]]),
                json!([["p", ["items"], 1, 0, [{ "id": f1.id(), "mode": "followUp", "content": "f1" }]]]),
                json!([["p", ["items"], 2, 0, [{ "id": w2.id(), "mode": "write", "entry": queued_note("w") }]]]),
                json!([["p", ["items"], 3, 0, [{ "id": f2.id(), "mode": "followUp", "content": "f2" }]]]),
                json!([["p", ["items"], 4, 0, [{ "id": w3.id(), "mode": "write", "entry": queued_note("w") }]]]),
            ]
        );
        first.release();
        input_.wait(&context()).await.unwrap();
        // Every write and the first follow-up leave; only f2 at index 3 remains. No retained value is carried.
        let removal = ops.lock()[5].clone();
        let removal_ops = removal.as_array().unwrap();
        assert!(
            removal_ops
                .iter()
                .all(|op| op[0] == "p" && op[4].as_array().unwrap().is_empty())
        );
        assert!(removal_ops.contains(&json!(["p", ["items"], 4, 1, []])));
        assert!(!pi_durable_rs_js::stringify(&removal).contains("f2"));
        f2.wait(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_a_stale_write_at_once_while_idle_and_a_queued_one_behind_waiting_items() {
        let setup = setup();
        let failing = gated(failure("invalid request"));
        setup
            .faux
            .set_responses(vec![failing.step.clone(), answer("for f").into()]);
        let (harness, root) = open(&setup).await;
        let old = append(root.as_ref(), "note").await;
        reset(root.as_ref(), None).await;
        let before = entries(root.as_ref()).await.len();
        let idle = submit(
            root.as_ref(),
            write(json!({ "kind": "summary", "head": old.id })),
        )
        .await;
        assert_match_object(
            &wait(&idle).await,
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        assert_eq!(entries(root.as_ref()).await.len(), before);

        // After a failed run, a follow-up waits; a stale write queues behind it and the boundary rejects it.
        let input_ = submit(root.as_ref(), input("a")).await;
        failing.reached().await;
        let f = submit(root.as_ref(), input("f")).await;
        failing.release();
        input_.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        let queued = submit(
            root.as_ref(),
            write(json!({ "kind": "summary", "head": old.id })),
        )
        .await;
        assert_match_object(
            &wait(&queued).await,
            &json!({ "status": "unanswered", "reason": "stale" }),
        );
        assert_match_object(&wait(&f).await, &json!({ "status": "done" }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_an_onyield_continuation_across_a_queued_plain_write_with_the_run_s_original_input()
     {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("second").into()]);
        add_hooks(
            &setup.registry,
            &GENERATION_TASK,
            continue_once(false),
            None,
        );
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let write_ = submit(root.as_ref(), write(queued_note("w"))).await;
        first.release();
        input_.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant:first",
                "note:w",
                "pi.user:more",
                "pi.assistant:second",
            ]
        );
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": all.last().unwrap().id }),
        );
        assert_match_object(&status(&write_).await, &json!({ "status": "done" }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn drops_an_onyield_continuation_for_a_queued_reset() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        add_hooks(&setup.registry, &GENERATION_TASK, continue_once(true), None);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        reset(root.as_ref(), None).await;
        first.release();
        input_.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        assert_match_object(&status(&input_).await, &json!({ "status": "done" }));
        assert_eq!(
            transcript_of(root.as_ref()).await,
            ["pi.user:a", "pi.assistant:first", "pi.reset"]
        );
        assert_eq!(call_count(&setup), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn adds_every_steer_to_the_run_at_the_posttools_boundary_with_steeringmode_all() {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(&setup, &gate, None);
        setup.faux.set_responses(vec![
            hold(),
            answer("after tools").into(),
            answer("follow-up").into(),
        ]);
        let (harness, root) = open(&setup).await;
        setup.settings.lock().steering_mode = Some(QueueMode::All);
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let steer = |content: &'static str| json!({ "type": "input", "content": content, "whenBusy": "steer" });
        let s1 = submit(root.as_ref(), steer("s1")).await;
        let f = submit(root.as_ref(), input("f")).await;
        let s2 = submit(root.as_ref(), steer("s2")).await;
        gate.resolve(());
        f.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.user:s1",
                "pi.user:s2",
                "pi.assistant:after tools",
                "pi.user:f",
                "pi.assistant:follow-up",
            ]
        );
        let answers = answers(&all);
        for submission in [&input_, &s1, &s2] {
            assert_match_object(
                &status(submission).await,
                &json!({ "status": "done", "answer": answers[1].id }),
            );
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn queues_an_idle_steer_behind_waiting_items_and_places_it_with_the_first_follow_up_in_id_order()
     {
        let setup = setup();
        let failing = gated(failure("invalid request"));
        setup
            .faux
            .set_responses(vec![failing.step.clone(), answer("both").into()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        failing.reached().await;
        let f = submit(root.as_ref(), input("f")).await;
        failing.release();
        input_.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        let steer = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "s", "whenBusy": "steer" }),
        )
        .await;
        let settled = wait(&steer).await;
        assert_eq!(settled["status"], "done");
        assert_match_object(
            &status(&f).await,
            &json!({ "status": "done", "answer": settled["answer"] }),
        );
        let all = transcript_of(root.as_ref()).await;
        assert_eq!(
            all[all.len() - 3..],
            ["pi.user:f", "pi.user:s", "pi.assistant:both"]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn starts_a_queued_follow_up_after_a_terminating_round() {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(
                json!({ "output": [], "control": { "terminate": true } }),
            )),
        );
        setup
            .faux
            .set_responses(vec![hold(), answer("follow-up").into()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let f = submit(root.as_ref(), input("f")).await;
        gate.resolve(());
        f.wait(&context()).await.unwrap();
        let calling = entries(root.as_ref())
            .await
            .into_iter()
            .find(|entry| entry.kind == "pi.assistant")
            .unwrap();
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": calling.id }),
        );
        assert_eq!(
            transcript_of(root.as_ref()).await,
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.user:f",
                "pi.assistant:follow-up",
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn writes_only_the_last_handoff_in_call_order_and_runs_queued_follow_ups_after_the_continuing_run()
     {
        let setup = setup();
        let first_gate = deferred::<()>();
        let second_gate = deferred::<()>();
        hold_tool(
            &setup,
            &first_gate,
            Some(tool_result(
                json!({ "output": [], "control": { "handoff": "one" } }),
            )),
        );
        {
            let second_gate = second_gate.promise.clone();
            add_tool(
                &setup.registry,
                tool(
                    "later",
                    "Finishes first",
                    Arc::new(move |_, _, _| {
                        let second_gate = second_gate.clone();
                        async move {
                            second_gate.await?;
                            Ok(ToolReturn::Result(tool_result(
                                json!({ "output": [], "control": { "handoff": "two" } }),
                            )))
                        }
                        .boxed()
                    }),
                ),
                None,
            );
        }
        let round = calls(&[("hold", "c1"), ("later", "c2")]);
        setup.faux.set_responses(vec![
            round.into(),
            answer("after handoff").into(),
            answer("follow-up").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let f = submit(root.as_ref(), input("f")).await;
        second_gate.resolve(());
        live_until(&harness, root.id(), |live| {
            live["tools"][1]["status"] == "done"
        })
        .await;
        first_gate.resolve(());
        f.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                "pi.user:a",
                "pi.assistant",
                "pi.tool-result",
                "pi.tool-result",
                "pi.reset:two",
                "pi.assistant:after handoff",
                "pi.user:f",
                "pi.assistant:follow-up",
            ]
        );
        let answers = answers(&all);
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_the_inbox_alone_when_the_run_s_task_is_aborted() {
        let setup = setup();
        let first = gated(answer("never"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let f = submit(root.as_ref(), input("f")).await;
        let task_id = run_task(harness.as_ref(), root.id()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        assert_match_object(
            &wait(&input_).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(status(&f).await["status"], "queued");
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([[f.id(), "followUp"]])
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn returns_a_queued_submission_for_its_repeated_request_id_without_a_second_item() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let request = json!({ "type": "input", "content": "f", "requestId": "r" });
        let queued = submit(root.as_ref(), request.clone()).await;
        let again = submit(root.as_ref(), request).await;
        assert_eq!(again.id(), queued.id());
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([[queued.id(), "followUp"]])
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn withdraws_a_middle_item_with_one_positional_removal() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let mut items = Vec::new();
        for text in ["x", "y", "z"] {
            items.push(submit(root.as_ref(), input(text)).await);
        }
        let ops = inbox_ops(harness.as_ref());
        items[1].abort(&context()).await.unwrap();
        assert_eq!(*ops.lock(), vec![json!([["p", ["items"], 1, 1, []]])]);
        assert_eq!(
            inbox(harness.as_ref(), root.as_ref()).await,
            json!([[items[0].id(), "followUp"], [items[2].id(), "followUp"]])
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stores_the_inbox_as_a_base_exactly_when_it_becomes_empty() {
        let written: Arc<Mutex<Vec<(&'static str, bool)>>> = Arc::default();
        let inbox_id: Arc<Mutex<Option<DocumentId>>> = Arc::default();
        let storage = Arc::new(RecordingStorage {
            memory: MemoryStorage::new(),
            written: written.clone(),
            inbox_id: inbox_id.clone(),
        });
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("second").into()]);
        let (harness, root) = open_on(storage, &setup).await;
        harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
            for change in document_changes(publication) {
                let record = match &change {
                    DocumentCommitChange::Change { record, .. }
                    | DocumentCommitChange::Retire { record, .. }
                    | DocumentCommitChange::Copy { record, .. } => record,
                };
                if record.kind == "pi.inbox" {
                    *inbox_id.lock() = Some(record.id);
                }
            }
        })));
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        submit(root.as_ref(), input("f1")).await;
        let f2 = submit(root.as_ref(), input("f2")).await;
        first.release();
        input_.wait(&context()).await.unwrap();
        f2.wait(&context()).await.unwrap();
        // The inbox ID is learned from the f1 push; later writes: the f2 push, removing f1, and emptying the inbox.
        assert_eq!(
            *written.lock(),
            vec![("delta", false), ("delta", false), ("base", true)]
        );
        harness.close(&context()).await.unwrap();
    }

    #[test]
    fn keeps_a_complete_inbox_base_exactly_while_it_is_empty_and_a_usage_base_on_every_change() {
        let info = CheckpointInfo {
            deltas_since_base: 1000,
        };
        let item = json!({ "id": 1, "mode": "followUp", "content": "x" });
        let checkpoint = |value: JsonValue| {
            (INBOX_DOC.definition.checkpoint_when)(&Json::from(value), &[], info).unwrap()
        };
        assert!(checkpoint(json!({ "items": [] })));
        assert!(!checkpoint(json!({ "items": [item] })));
        assert!(
            (USAGE_DOC.definition.checkpoint_when)(
                &Json::from(json!({ "models": {}, "tools": {} })),
                &[],
                info
            )
            .unwrap()
        );
    }
}

/// `MemoryStorage` that records, for each write of the inbox document, whether it is a base or a delta and whether a
/// base is empty.
struct RecordingStorage {
    memory: MemoryStorage,
    written: Arc<Mutex<Vec<(&'static str, bool)>>>,
    inbox_id: Arc<Mutex<Option<DocumentId>>>,
}

#[async_trait]
impl Storage for RecordingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        let inbox_id = *self.inbox_id.lock();
        for write in batches.iter().flatten() {
            let StorageWrite::DocumentChange { id, content } = write else {
                continue;
            };
            if Some(*id) != inbox_id {
                continue;
            }
            let entry = match content {
                DocumentContent::Base { value, .. } => (
                    "base",
                    value
                        .get("items")
                        .and_then(Json::as_array)
                        .is_some_and(Vec::is_empty),
                ),
                DocumentContent::Delta { .. } => ("delta", false),
            };
            self.written.lock().push(entry);
        }
        self.memory.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.memory.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.memory.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.memory.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.memory
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.memory
            .entry_in(conversation_id, id, call_context)
            .await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.memory
            .find_latest_head_marker(conversation_id, at_or_before_entry_id, call_context)
            .await
    }

    async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<EntryRecord, Cursor>, AbortReason> {
        self.memory
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.memory.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.memory
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.memory
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.memory
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.memory.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.memory.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.memory
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.memory.close(close_context).await
    }
}

/// The assistant messages of `entries`, oldest first.
fn assistant_messages(entries: &[EntryRecord]) -> Vec<AssistantMessage> {
    entries
        .iter()
        .filter(|entry| entry.kind == "pi.assistant")
        .map(|entry| match &entry.model.as_ref().unwrap()[0] {
            Message::Assistant(message) => message.clone(),
            other => panic!("not an assistant message: {other:?}"),
        })
        .collect()
}

async fn usage_of(harness: &dyn Harness, conversation: ConversationId) -> JsonValue {
    let usage = harness
        .snapshot(
            &USAGE_DOC.erased(),
            DocArgs::owned(conversation),
            &context(),
        )
        .await
        .unwrap()
        .expect("pi.usage exists");
    js(&usage.to_value())
}

mod usage {
    use super::*;

    #[tokio::test]
    async fn totals_assistant_usage_per_model_and_tool_usage_per_tool_and_sums_the_session() {
        let setup = setup();
        let spent = json!({
            "input": 1,
            "output": 2,
            "cacheRead": 3,
            "cacheWrite": 4,
            "totalTokens": 10,
            "cost": { "input": 0.1, "output": 0.2, "cacheRead": 0.3, "cacheWrite": 0.4, "total": 1 },
        });
        let gate = deferred::<()>();
        gate.resolve(());
        hold_tool(
            &setup,
            &gate,
            Some(tool_result(json!({ "output": [], "usage": spent }))),
        );
        setup
            .faux
            .set_responses(vec![hold(), answer("done").into(), answer("other").into()]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("a")).await).await;
        let all = entries(root.as_ref()).await;
        let assistants = assistant_messages(&all);
        let sum = |field: fn(&Usage) -> f64| {
            assistants
                .iter()
                .map(|message| field(&message.usage))
                .sum::<f64>()
        };
        let expected = js(&json!({
            "input": sum(|usage| usage.input),
            "output": sum(|usage| usage.output),
            "totalTokens": sum(|usage| usage.total_tokens),
        }));
        let usage = usage_of(harness.as_ref(), root.id()).await;
        assert_match_object(&usage["models"]["faux/faux-1"], &expected);
        assert_eq!(usage["tools"], json!({ "hold": spent }));
        let result = all
            .iter()
            .find(|entry| entry.kind == "pi.tool-result")
            .unwrap();
        let Message::ToolResult(result) = &result.model.as_ref().unwrap()[0] else {
            panic!("not a tool result");
        };
        assert_eq!(json_of(&result.usage), spent);

        // A fork starts at zero; the Session total adds every conversation once.
        let fork = root
            .fork(
                all.last().unwrap().id,
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(
            usage_of(harness.as_ref(), fork.id()).await,
            json!({ "models": {}, "tools": {} })
        );
        wait(&submit(fork.as_ref(), input("b")).await).await;
        let fork_usage =
            usage_of(harness.as_ref(), fork.id()).await["models"]["faux/faux-1"].clone();
        let total = json_of(&harness.usage(&context()).await.unwrap());
        assert_eq!(
            total["models"]["faux/faux-1"]["output"].as_f64().unwrap(),
            expected["output"].as_f64().unwrap() + fork_usage["output"].as_f64().unwrap()
        );
        assert_eq!(total["tools"], json!({ "hold": spent }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn counts_failed_attempts_converted_partials_and_tool_usage_replaced_by_aftertool() {
        let setup = streaming_setup(200.0);
        let spent = json!({
            "input": 5,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 5,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        });
        let gate = deferred::<()>();
        gate.resolve(());
        hold_tool(&setup, &gate, None);
        {
            let usage = super::spent(spent.clone());
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    after_tool: Some(Arc::new(move |_call, result, _api, _context| {
                        let usage = usage.clone();
                        async move {
                            Ok(Some(ToolExecutionResult {
                                usage: Some(usage),
                                ..result
                            }))
                        }
                        .boxed()
                    })),
                    ..ToolHooks::default()
                },
                None,
            );
        }
        let retryable = failure("503 Service Unavailable");
        setup.faux.set_responses(vec![
            retryable.into(),
            hold(),
            answer("done").into(),
            answer(&"x".repeat(400)).into(),
        ]);
        let (harness, root) = open(&setup).await;
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(1.0),
            base_delay_ms: Some(1.0),
            max_agent_delay_ms: None,
        });
        wait(&submit(root.as_ref(), input("a")).await).await;
        assert_eq!(
            usage_of(harness.as_ref(), root.id()).await["tools"],
            json!({ "hold": spent })
        );

        // A partial committed while streaming becomes an aborted entry on abort; its usage counts too.
        let input_ = submit(root.as_ref(), input("b")).await;
        live_until(&harness, root.id(), |live| {
            !live["generation"]["message"].is_null()
        })
        .await;
        let task_id = run_task(harness.as_ref(), root.id()).await;
        harness.abort_task(task_id, &context()).await.unwrap();
        input_.wait(&context()).await.unwrap();
        let assistants = assistant_messages(&entries(root.as_ref()).await);
        assert_eq!(
            assistants
                .iter()
                .map(|message| json_of(&message.stop_reason))
                .collect::<Vec<_>>(),
            [
                json!("error"),
                json!("toolUse"),
                json!("stop"),
                json!("aborted")
            ]
        );
        let output: f64 = assistants.iter().map(|message| message.usage.output).sum();
        assert_eq!(
            usage_of(harness.as_ref(), root.id()).await["models"]["faux/faux-1"]["output"]
                .as_f64()
                .unwrap(),
            output
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_tools_named_like_object_prototype_keys_in_the_ledger_and_the_session_total() {
        let setup = setup();
        let (harness, root) = open(&setup).await;
        let usage = spent(json!({
            "input": 1,
            "output": 1,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 2,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        }));
        let names = ["constructor", "__proto__", "toString"];
        for name in names {
            for _ in 0..2 {
                let (id, usage) = (root.id(), usage.clone());
                commit(root.as_ref(), move |tx| {
                    async move { record_usage(tx, id, UsageBucket::Tools, name, &usage).await }
                        .boxed()
                })
                .await
                .unwrap();
            }
        }
        let total = harness.usage(&context()).await.unwrap();
        assert_eq!(total.tools.keys().collect::<Vec<_>>(), names);
        for name in names {
            assert_eq!(total.tools.get(name).map(|usage| usage.output), Some(2.0));
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn adds_a_host_s_own_model_spend_through_record_usage_in_a_commit_of_its_own() {
        let setup = setup();
        let (harness, root) = open(&setup).await;
        let usage = spent(json!({
            "input": 0,
            "output": 0,
            "cacheRead": 40,
            "cacheWrite": 0,
            "totalTokens": 40,
            "cost": { "input": 0, "output": 0, "cacheRead": 0.5, "cacheWrite": 0, "total": 0.5 },
        }));
        let id = root.id();
        commit(root.as_ref(), move |tx| {
            async move {
                pi_durable_rs::record_usage(
                    tx,
                    id,
                    pi_durable_rs::UsageBucket::Models,
                    "faux/faux-1",
                    &usage,
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let total = harness.usage(&context()).await.unwrap();
        assert_eq!(
            total
                .models
                .get("faux/faux-1")
                .map(|usage| usage.cache_read),
            Some(40.0)
        );
        assert!(total.tools.is_empty());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_usage_totals_exact_across_reopen_counting_a_partial_converted_after_reopen_once()
    {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-usage-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let setup = streaming_setup(200.0);
        setup.faux.set_responses(vec![
            answer("first").into(),
            answer(&"x".repeat(400)).into(),
            answer("again").into(),
        ]);
        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        wait(&submit(root.as_ref(), input("a")).await).await;
        submit(root.as_ref(), input("b")).await;
        live_until(&harness, root.id(), |live| {
            !live["generation"]["message"].is_null()
        })
        .await;
        // Closing mid-stream keeps the committed partial; the reopened request converts it into an aborted entry.
        harness.close(&context()).await.unwrap();
        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        harness.resume().unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        let assistants = assistant_messages(&entries(root.as_ref()).await);
        assert_eq!(
            assistants
                .iter()
                .map(|message| json_of(&message.stop_reason))
                .collect::<Vec<_>>(),
            [json!("stop"), json!("aborted"), json!("stop")]
        );
        let total =
            json_of(&harness.usage(&context()).await.unwrap())["models"]["faux/faux-1"].clone();
        let sum = |field: fn(&Usage) -> f64| {
            assistants
                .iter()
                .map(|message| field(&message.usage))
                .sum::<f64>()
        };
        assert_eq!(
            [
                total["input"].as_f64().unwrap(),
                total["output"].as_f64().unwrap(),
                total["totalTokens"].as_f64().unwrap(),
            ],
            [
                sum(|usage| usage.input),
                sum(|usage| usage.output),
                sum(|usage| usage.total_tokens),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_usage_as_numeric_sets_on_the_ledger_in_the_entry_s_commit() {
        let setup = setup();
        setup
            .faux
            .set_responses(vec![answer("one").into(), answer("two").into()]);
        let (harness, root) = open(&setup).await;
        let commits: Arc<Mutex<Vec<(usize, JsonValue)>>> = Arc::default();
        {
            let commits = commits.clone();
            harness.observe_commits(Arc::new(Advance(move |publication: &CommitPublication| {
                for change in document_values(publication) {
                    let DocumentCommitChange::Change { record, ops, .. } = change else {
                        continue;
                    };
                    if record.kind != "pi.usage" {
                        continue;
                    }
                    let entries = publication
                        .changes
                        .iter()
                        .filter(|other| {
                            matches!(other, CommitChange::Table(TableCommitChange::Entry { .. }))
                        })
                        .count();
                    commits.lock().push((entries, json_of(&ops.to_vec())));
                }
            })));
        }
        wait(&submit(root.as_ref(), input("a")).await).await;
        wait(&submit(root.as_ref(), input("b")).await).await;
        let commits = commits.lock().clone();
        assert_eq!(commits.len(), 2);
        let first = commits[0].1.as_array().unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0][0], "s");
        assert_eq!(first[0][1], json!(["models", "faux/faux-1"]));
        assert!(first[0][2].is_object());
        assert!(
            commits[1]
                .1
                .as_array()
                .unwrap()
                .iter()
                .all(|op| op[0] == "s" && op[1][1] == "faux/faux-1")
        );
        assert!(commits.iter().all(|(entries, _)| *entries >= 1));
        harness.close(&context()).await.unwrap();
    }
}
