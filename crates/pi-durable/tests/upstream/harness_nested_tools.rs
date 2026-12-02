//! Port of packages/durable/test/harness-nested-tools.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Results, slots, task records and documents are compared as their JSON; `expect.any(Number)` checks that the
//!   member is a number and then takes its value, and `not.toHaveProperty` checks that the member is absent.
//! - A nested call upstream starts without awaiting it (`void api.executeTool(...)`) is polled once, as a JavaScript
//!   call runs up to its first `await` at the call, and then spawned on the Harness runtime.
//! - `storage.commit` replaced to record created documents is [`RecordingStorage`], which wraps `MemoryStorage` and
//!   delegates every Storage method.
//! - `(tx as { setTask }).setTask(...)` is `Transaction::set_task` through `commitWith` on the Harness's Session.
//! - Waits on Harness progress (`eventually`) poll in real time (`wait_for`), since the Harness core runs on its own
//!   runtime.
//! - Details that are not JSON (`{ count: 1n }`, a bigint) do not exist in Rust; details nested deeper than
//!   `pi_js::depth::MAX_DEPTH` fail the result commit the same way, which faults the task (harness/tool.rs).
//! - `prepareArguments` returning `{ text: undefined }` returns `{}`: Rust JSON has no `undefined` member.
//! - Temporary directories are `tempfile` directories that the tests keep until they end, where upstream removes them
//!   in `afterEach`.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chord::context::{Context, with_abort_signal};
use chord::delta::{Json, apply_immutable};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{
    AssistantMessage, Message, StopReason, TextContent, TextOrImageContent, ToolResultMessage,
};
use pi_durable::entries::{ASSISTANT_ENTRY, TOOL_RESULT_ENTRY};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::tool::{NESTED_CALL_DOC, TOOL_TASK};
use pi_durable::harness::types::{
    BeforeToolDecision, ExecuteToolOptions, Harness, NestedToolExecutionResult, OutputChunk,
    SubmissionDraft, ToolDiagnostic, ToolExecute, ToolExecutionApi, ToolExecutionResult, ToolHooks,
    ToolRegistration, ToolReplay, ToolReturn,
};
use pi_durable::harness::usage::USAGE_DOC;
use pi_durable::harness::view::ConversationView;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocArgs,
    DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord, EntryDraft, EntryId, EntryQuery,
    EntryRecord, HeadMarker, Page, Seq, Session, Storage, StorageWrite, StoredDocument,
    StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskOptions,
    TaskOwnership, TaskQuery, TaskRecord, Tx,
};
use pi_js::{AbortController, AbortReason};
use pi_schema::builders::{obj, opt, str};
use serde_json::{Map, Value as JsonValue, json};
use tempfile::TempDir;

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::live_support::{
    ended_at, nested_result_of, nested_results, slots_of, start_order, view_history,
};
use crate::session_support::{
    ValueCall, assert_match_object, change, context, message, on_value, plain_error, started,
};
use crate::task_support::{aborted, deferred};

fn parameters() -> JsonValue {
    obj([("text", opt(str()).into())]).into_value()
}

/// A tool's `execute` from an async closure.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

fn tool(name: &str, execute: ToolExecute) -> ToolRegistration {
    tool_with(name, execute, |_| {})
}

fn tool_with(
    name: &str,
    execute: ToolExecute,
    extra: impl FnOnce(&mut ToolRegistration),
) -> ToolRegistration {
    let mut registration = ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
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

/// `{}`.
fn empty() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult::default()))
}

/// `{ output: [{ type: "text", text }] }`.
fn text_output(text: impl Into<String>) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(text.into()))].into()),
        ..ToolExecutionResult::default()
    }))
}

/// A result read from its JSON.
fn result_of(value: JsonValue) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(
        serde_json::from_value(value).expect("a tool execution result"),
    ))
}

/// The `text` argument, or `""`.
fn text_arg(args: &JsonValue) -> String {
    args.get("text")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_owned()
}

/// Returns `echo <text>` and counts its runs.
struct Echo {
    registration: ToolRegistration,
    runs: Arc<AtomicUsize>,
}

impl Echo {
    fn runs(&self) -> usize {
        self.runs.load(Ordering::SeqCst)
    }
}

fn echo_tool() -> Echo {
    let runs: Arc<AtomicUsize> = Arc::default();
    let counted = runs.clone();
    let registration = tool(
        "echo",
        execute(move |args, _api, _context| {
            counted.fetch_add(1, Ordering::SeqCst);
            async move { text_output(format!("echo {}", text_arg(&args))) }
        }),
    );
    Echo { registration, runs }
}

fn call(name: &str, args: JsonValue, id: &str) -> FauxResponseStep {
    call_message(name, args, id).into()
}

fn call_message(name: &str, args: JsonValue, id: &str) -> AssistantMessage {
    let JsonValue::Object(args) = args else {
        panic!("call arguments are an object");
    };
    faux_assistant_message(
        faux_tool_call(
            name,
            args,
            FauxToolCallOptions {
                id: Some(id.to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

fn call1(name: &str) -> FauxResponseStep {
    call(name, json!({}), "c1")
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

/// The text of a result message.
fn text(result: Option<&ToolResultMessage>) -> String {
    let Some(result) = result else {
        return String::new();
    };
    result
        .content
        .iter()
        .map(|item| match item {
            TextOrImageContent::Text(text) => text.text.to_string(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// The value a schema-less nested call gives programs, when it is text.
fn nested_text(result: Option<&NestedToolExecutionResult>) -> String {
    match result.and_then(|result| result.structured_output.as_ref()) {
        Some(JsonValue::String(text)) => text.clone(),
        _ => String::new(),
    }
}

fn as_json(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).expect("a JSON value")
}

/// Checks that each of `keys` of `value` is a number, as `expect.any(Number)` does.
#[track_caller]
fn any_numbers(value: &JsonValue, keys: &[&str]) {
    for key in keys {
        assert!(
            value.get(*key).is_some_and(JsonValue::is_number),
            "expected a number at {key} in {value}"
        );
    }
}

/// `expected` with each of `keys` taken from `actual`, once checked to be numbers.
#[track_caller]
fn with_numbers_of(actual: &JsonValue, mut expected: JsonValue, keys: &[&str]) -> JsonValue {
    any_numbers(actual, keys);
    for key in keys {
        expected[*key] = actual[*key].clone();
    }
    expected
}

/// `harness.commit(change, context)`.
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

async fn tool_tasks(harness: &dyn Harness) -> Vec<TaskRecord> {
    harness_commit(harness, |tx| {
        async move {
            let query = TaskQuery {
                kind: Some(TOOL_TASK.definition.name.clone()),
                ..TaskQuery::default()
            };
            Ok(tx.scan_tasks(query, 100, None).await?.items)
        }
        .boxed()
    })
    .await
}

async fn live_doc(harness: &dyn Harness, id: ConversationId) -> Option<JsonValue> {
    harness
        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

async fn nested_call_doc(harness: &dyn Harness, task: TaskId, key: &str) -> Option<JsonValue> {
    harness
        .snapshot(
            &NESTED_CALL_DOC.erased(),
            DocArgs::owned_key(task, key),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| value.to_value())
}

fn status_of(settled: &impl serde::Serialize) -> JsonValue {
    as_json(settled)["status"].clone()
}

struct RunOnce {
    harness: Arc<dyn Harness>,
    root: Arc<dyn pi_durable::harness::types::Conversation>,
    status: JsonValue,
    entries: Vec<EntryRecord>,
}

async fn run_once(setup: &ChatSetup, responses: Vec<FauxResponseStep>) -> RunOnce {
    setup.faux.set_responses(responses);
    let OpenedChat { harness, root } = open_chat(
        Arc::new(MemoryStorage::new()),
        setup,
        OpenChatOptions::default(),
    )
    .await
    .unwrap();
    let settled = root
        .submit(input("go"), &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
    let entries = all_entries(root.as_ref(), None).await.unwrap();
    RunOnce {
        harness,
        root,
        status: status_of(&settled),
        entries,
    }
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

/// A directory for one SQLite database, removed when the returned guard drops, and the database's path.
fn sqlite_path(prefix: &str) -> (TempDir, PathBuf) {
    let directory = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();
    let path = directory.path().join("session.sqlite");
    (directory, path)
}

fn options(key: Option<&str>) -> Option<ExecuteToolOptions> {
    Some(ExecuteToolOptions {
        key: key.map(str::to_owned),
        progress: None,
    })
}

fn keyed(key: &str) -> Option<ExecuteToolOptions> {
    options(Some(key))
}

/// `void api.executeTool(...)`: start the call now, as a JavaScript call runs up to its first `await`, and let it run
/// on without anyone awaiting it.
async fn start_call(
    api: &Arc<dyn ToolExecutionApi>,
    name: &str,
    args: JsonValue,
    call_context: &Context,
    options: Option<ExecuteToolOptions>,
) -> tokio::task::JoinHandle<Result<NestedToolExecutionResult, AbortReason>> {
    let api = api.clone();
    let name = name.to_owned();
    let call_context = call_context.clone();
    let future = async move { api.execute_tool(&name, args, &call_context, options).await }.boxed();
    tokio::spawn(started(future).await)
}

fn signal_of(call_context: &Context) -> pi_js::abort::AbortSignal {
    call_context
        .abort_signal()
        .expect("a call context has a signal")
        .clone()
}

fn usage() -> JsonValue {
    json!({
        "input": 1,
        "output": 2,
        "cacheRead": 0,
        "cacheWrite": 0,
        "totalTokens": 3,
        "cost": { "input": 0.1, "output": 0.2, "cacheRead": 0, "cacheWrite": 0, "total": 0.3 },
    })
}

/// The kind and key of every document created, in commit order.
type Written = Arc<Mutex<Vec<(String, Option<String>)>>>;

/// Upstream's replaced `storage.commit`: records the kind and key of every document a commit creates.
struct RecordingStorage {
    inner: Arc<MemoryStorage>,
    written: Written,
}

#[async_trait]
impl Storage for RecordingStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        for write in batches.iter().flatten() {
            if let StorageWrite::DocumentCreate { record, .. } = write {
                self.written
                    .lock()
                    .push((record.kind.clone(), record.key.clone()));
            }
        }
        self.inner.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.inner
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
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.inner
            .scan_submissions(query, limit, cursor, call_context)
            .await
    }

    async fn submission_by_request(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner
            .submission_by_request(conversation_id, request_id, call_context)
            .await
    }

    async fn find_document(
        &self,
        address: &DocumentAddress,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<DocumentRecord>, AbortReason> {
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.inner.close(close_context).await
    }
}

/// The outcome of a terminal task record, as JSON.
fn outcome(record: &TaskRecord) -> Option<JsonValue> {
    let state = as_json(&record.state);
    (state["status"] == "terminal").then(|| state["outcome"].clone())
}

fn is_nested(task: &TaskRecord) -> bool {
    task.input["kind"] == "nested"
}

mod nested_tool_calls {
    use super::*;

    #[tokio::test]
    async fn stores_one_document_per_nested_call_keyed_by_its_key_written_only_by_that_call() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    let (a, b) = futures::join!(
                        api.execute_tool("echo", json!({ "text": "a" }), &call_context, None),
                        api.execute_tool(
                            "echo",
                            json!({ "text": "b" }),
                            &call_context,
                            keyed("named")
                        ),
                    );
                    a?;
                    b?;
                    empty()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call1("batch"), done()]);
        // Per document written, the keys of the nested calls it holds.
        let written: Written = Arc::default();
        let storage = Arc::new(RecordingStorage {
            inner: Arc::new(MemoryStorage::new()),
            written: written.clone(),
        });
        let OpenedChat { harness, root } = open_chat(storage, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let nested: Vec<(String, Option<String>)> = written
            .lock()
            .iter()
            .filter(|(kind, _)| kind.starts_with("pi.tool."))
            .cloned()
            .collect();
        let kind = NESTED_CALL_DOC.definition.kind.clone();
        assert_eq!(
            nested,
            [
                (kind.clone(), Some("1".to_owned())),
                (kind, Some("named".to_owned())),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_nested_call_of_an_aborted_caller_and_leaves_no_document_for_it() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let started = deferred::<()>();
        let marked = deferred::<()>();
        let rejected: Arc<Mutex<Option<String>>> = Arc::default();
        let caller: Arc<Mutex<Option<TaskId>>> = Arc::default();
        {
            let (started, marked, rejected, caller) = (
                started.clone(),
                marked.clone(),
                rejected.clone(),
                caller.clone(),
            );
            add_tool(
                &setup.registry,
                tool(
                    "late",
                    execute(move |_args, api, _call_context| {
                        let (started, marked, rejected, caller) = (
                            started.clone(),
                            marked.clone(),
                            rejected.clone(),
                            caller.clone(),
                        );
                        async move {
                            *caller.lock() = Some(api.task_id());
                            started.resolve(());
                            marked.promise.await?;
                            // Its context is aborted too, so pass one that is not: the admission itself must refuse.
                            if let Err(error) = api
                                .execute_tool("echo", json!({ "text": "a" }), &context(), None)
                                .await
                            {
                                *rejected.lock() = Some(message(&error));
                            }
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("late"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        started.promise.await.unwrap();
        let caller_id = caller.lock().unwrap();
        harness_impl(harness.as_ref())
            .unwrap()
            .session()
            .commit_with(
                change(move |tx| {
                    async move {
                        let mut record = tx.task(caller_id).await?.expect("the caller's task");
                        record.abort_requested = true;
                        tx.set_task(record)
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        marked.resolve(());
        submission.wait(&context()).await.unwrap();
        let rejected = rejected
            .lock()
            .clone()
            .expect("the nested call was rejected");
        assert!(
            ["abort mark", "aborted", "has settled"]
                .iter()
                .any(|pattern| rejected.contains(pattern)),
            "unexpected rejection {rejected:?}"
        );
        assert_eq!(
            nested_call_doc(harness.as_ref(), caller_id, "1").await,
            None
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_a_nested_call_as_its_own_tool_task_and_returns_its_result_to_the_caller_not_the_transcript()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let nested: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            let result = api
                                .execute_tool("echo", json!({ "text": "a" }), &call_context, None)
                                .await?;
                            let got = format!("got {}", nested_text(Some(&result)));
                            *nested.lock() = Some(result);
                            text_output(got)
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce {
            harness,
            root,
            status,
            entries,
        } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(status, "done");
        let tasks = tool_tasks(harness.as_ref()).await;
        let (parent, child) = (&tasks[0], &tasks[1]);
        let nested = as_json(&nested.lock().clone().unwrap());
        assert_eq!(
            nested,
            with_numbers_of(
                &nested,
                json!({
                    "taskId": child.id,
                    "structuredOutput": "echo a",
                    "isError": false,
                    "diagnostics": [],
                    "durationMs": 0,
                }),
                &["durationMs"]
            )
        );
        // One result entry: the model-issued call's, which records nothing of its nested calls.
        let found = results(&entries);
        assert_eq!(
            found
                .iter()
                .map(|result| (result.tool_call_id.clone(), text(Some(result))))
                .collect::<Vec<_>>(),
            [("c1".to_owned(), "got echo a".to_owned())]
        );
        assert!(as_json(&found[0]).get("nestedCalls").is_none());
        assert_match_object(&parent.input, &json!({ "kind": "model", "callId": "c1" }));
        assert_eq!(child.owner, Some(parent.id));
        assert_eq!(
            child.input,
            json!({
                "kind": "nested",
                "parent": parent.id,
                "parentCallId": "c1",
                "key": "1",
                "call": { "type": "toolCall", "id": "c1/1", "name": "echo", "arguments": { "text": "a" } },
            })
        );
        // The receipt stays small: the result lived in the caller's documents, which retired with it.
        assert_eq!(
            as_json(&child.state),
            json!({
                "status": "terminal",
                "outcome": { "status": "completed", "result": { "kind": "nested" } },
            })
        );
        assert_eq!(
            nested_call_doc(harness.as_ref(), parent.id, "1").await,
            None
        );
        assert_eq!(live_doc(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gives_each_nested_call_its_own_task_and_call_id() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let seen: Arc<Mutex<Vec<(TaskId, String)>>> = Arc::default();
        {
            let seen = seen.clone();
            add_tool(
                &setup.registry,
                tool(
                    "who",
                    execute(move |_args, api, _call_context| {
                        seen.lock().push((api.task_id(), api.call_id().to_owned()));
                        async { empty() }
                    }),
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    let (a, b) = futures::join!(
                        api.execute_tool("who", json!({}), &call_context, keyed("a")),
                        api.execute_tool("who", json!({}), &call_context, keyed("b")),
                    );
                    a?;
                    b?;
                    empty()
                }),
            ),
            None,
        );
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        let seen = seen.lock().clone();
        let mut call_ids: Vec<String> = seen.iter().map(|(_, call_id)| call_id.clone()).collect();
        call_ids.sort();
        assert_eq!(call_ids, ["c1/a", "c1/b"]);
        let task_ids: std::collections::HashSet<TaskId> =
            seen.iter().map(|(task_id, _)| *task_id).collect();
        assert_eq!(task_ids.len(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_the_tool_hooks_on_nested_calls_which_see_their_parent() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let parents: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let parents = parents.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(move |hook_call, _api, _context| {
                        parents.lock().push(as_json(&hook_call.parent));
                        let block = hook_call.parent.is_some()
                            && as_json(&hook_call.call.arguments)["text"] == "secret";
                        async move {
                            Ok(block.then(|| BeforeToolDecision {
                                block: Some("no secrets".to_owned()),
                                ..BeforeToolDecision::default()
                            }))
                        }
                        .boxed()
                    })),
                    after_tool: Some(Arc::new(|hook_call, result, _api, _context| {
                        async move {
                            if hook_call.parent.is_none() {
                                return Ok(None);
                            }
                            Ok(Some(ToolExecutionResult {
                                output: Some(
                                    vec![TextOrImageContent::Text(TextContent::new("rewritten"))]
                                        .into(),
                                ),
                                ..result
                            }))
                        }
                        .boxed()
                    })),
                },
                None,
            );
        }
        let nested: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            let first = api
                                .execute_tool(
                                    "echo",
                                    json!({ "text": "secret" }),
                                    &call_context,
                                    None,
                                )
                                .await?;
                            nested.lock().push(first);
                            let second = api
                                .execute_tool(
                                    "echo",
                                    json!({ "text": "public" }),
                                    &call_context,
                                    None,
                                )
                                .await?;
                            nested.lock().push(second);
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        let parent = &tool_tasks(harness.as_ref()).await[0];
        assert_eq!(
            parents.lock().clone(),
            [
                JsonValue::Null,
                json!({ "taskId": parent.id, "callId": "c1" }),
                json!({ "taskId": parent.id, "callId": "c1" }),
            ]
        );
        let nested = nested.lock().clone();
        assert_match_object(
            &as_json(&nested[0]),
            &json!({
                "isError": true,
                "diagnostics": [{ "severity": "error", "code": "blocked", "message": "Tool call blocked: no secrets" }],
            }),
        );
        assert_eq!(nested_text(nested.get(1)), "rewritten");
        assert_eq!(echo.runs(), 1);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn returns_an_error_result_for_an_unavailable_tool_and_invalid_arguments() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, echo_tool().registration, None);
        let nested: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            let missing = api
                                .execute_tool("missing", json!({}), &call_context, None)
                                .await?;
                            nested.lock().push(missing);
                            let invalid = api
                                .execute_tool(
                                    "echo",
                                    json!({ "text": { "not": "a string" } }),
                                    &call_context,
                                    None,
                                )
                                .await?;
                            nested.lock().push(invalid);
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        let found: Vec<(bool, Option<String>)> = nested
            .lock()
            .iter()
            .map(|result| {
                (
                    result.is_error,
                    result
                        .diagnostics
                        .first()
                        .and_then(|each| each.code.clone()),
                )
            })
            .collect();
        assert_eq!(
            found,
            [
                (true, Some("tool_unavailable".to_owned())),
                (true, Some("invalid_arguments".to_owned())),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn returns_the_call_a_key_already_names_and_rejects_reusing_the_key_for_another_call() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let reused: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let reused = reused.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let reused = reused.clone();
                        async move {
                            api.execute_tool(
                                "echo",
                                json!({ "text": "a" }),
                                &call_context,
                                keyed("k"),
                            )
                            .await?;
                            *reused.lock() = Some(
                                api.execute_tool(
                                    "echo",
                                    json!({ "text": "a" }),
                                    &call_context,
                                    keyed("k"),
                                )
                                .await?,
                            );
                            api.execute_tool(
                                "echo",
                                json!({ "text": "b" }),
                                &call_context,
                                keyed("k"),
                            )
                            .await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce {
            harness, entries, ..
        } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(echo.runs(), 1);
        assert_eq!(nested_text(reused.lock().as_ref()), "echo a");
        let found = text(results(&entries).first());
        assert!(
            found
                .contains("Nested call c1/k was already made with another tool or other arguments"),
            "unexpected result {found:?}"
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn matches_a_reused_key_s_arguments_regardless_of_key_order() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let runs: Arc<AtomicUsize> = Arc::default();
        {
            let runs = runs.clone();
            add_tool(
                &setup.registry,
                define_tool(ToolRegistration {
                    parameters: obj([("a", str().into()), ("b", str().into())]).into_value(),
                    ..tool(
                        "pair",
                        execute(move |args, _api, _call_context| {
                            runs.fetch_add(1, Ordering::SeqCst);
                            async move {
                                text_output(format!(
                                    "{}{}",
                                    args["a"].as_str().unwrap_or(""),
                                    args["b"].as_str().unwrap_or("")
                                ))
                            }
                        }),
                    )
                }),
                None,
            );
        }
        let nested: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            let first = api
                                .execute_tool(
                                    "pair",
                                    json!({ "a": "x", "b": "y" }),
                                    &call_context,
                                    keyed("k"),
                                )
                                .await?;
                            nested.lock().push(first);
                            let second = api
                                .execute_tool(
                                    "pair",
                                    json!({ "b": "y", "a": "x" }),
                                    &call_context,
                                    keyed("k"),
                                )
                                .await?;
                            nested.lock().push(second);
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let texts: Vec<String> = nested
            .lock()
            .iter()
            .map(|result| nested_text(Some(result)))
            .collect();
        assert_eq!(texts, ["xy", "xy"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_the_nested_calls_a_caller_left_running_when_it_returns_keeping_their_details() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "hang",
                    execute(move |_args, api, call_context| {
                        let running = running.clone();
                        async move {
                            api.output(OutputChunk::Text("partial\n"), None)?;
                            api.details(json!({ "step": 1 }), &call_context).await?;
                            running.resolve(());
                            aborted(signal_of(&call_context)).await
                        }
                    }),
                ),
                None,
            );
        }
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let running = running.clone();
                        async move {
                            let _abandoned =
                                start_call(&api, "hang", json!({}), &call_context, None).await;
                            running.promise.await?;
                            text_output("returned early")
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let nested = nested_results(harness.as_ref());
        let settled = root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        harness.wait_for_idle(&context()).await.unwrap();
        history.detach();
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(text(results(&entries).first()), "returned early");
        let child = &tool_tasks(harness.as_ref()).await[1];
        assert_match_object(
            &as_json(&child.state),
            &json!({
                "status": "terminal",
                "outcome": { "status": "aborted", "result": { "kind": "nested" } },
            }),
        );
        // The aborted call's result keeps its details; programs get no partial output, which only the model read.
        let live = history.live();
        let child_result =
            as_json(&nested_result_of(&live, &nested.lock(), "c1/1").expect("a nested result"));
        assert_match_object(
            &child_result,
            &json!({ "isError": true, "details": { "step": 1 } }),
        );
        assert!(child_result.get("structuredOutput").is_none());
        // The nested call ends before its caller.
        assert!(ended_at(&live, "c1/1") > 0);
        assert!(ended_at(&live, "c1/1") < ended_at(&live, "c1"));
        assert_eq!(live_doc(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_a_nested_call_s_usage_under_its_tool() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            tool(
                "paid",
                execute(|_args, _api, _call_context| async {
                    result_of(json!({ "usage": usage() }))
                }),
            ),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    api.execute_tool("paid", json!({}), &call_context, None)
                        .await?;
                    empty()
                }),
            ),
            None,
        );
        let RunOnce { harness, root, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        let state = harness
            .snapshot(&USAGE_DOC.erased(), DocArgs::owned(root.id()), &context())
            .await
            .unwrap()
            .map(|value| value.to_value())
            .expect("a usage document");
        assert_eq!(state["tools"], json!({ "paid": usage() }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_nested_calls_in_pi_live_nestedtools_with_their_parent() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let release = deferred::<()>();
        let running = deferred::<()>();
        {
            let (release, running) = (release.clone(), running.clone());
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |_args, api, call_context| {
                        let (release, running) = (release.clone(), running.clone());
                        async move {
                            api.output(OutputChunk::Text("working\n"), None)?;
                            api.details(json!({ "step": 1 }), &call_context).await?;
                            running.resolve(());
                            release.promise.await?;
                            text_output("slow done")
                        }
                    }),
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    let result = api
                        .execute_tool("slow", json!({}), &call_context, None)
                        .await?;
                    text_output(nested_text(Some(&result)))
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        assert!(history.live()[0].nested_tools.is_none());
        let nested = nested_results(harness.as_ref());
        let submission = root.submit(input("go"), &context()).await.unwrap();
        running.promise.await.unwrap();
        let live = live_doc(harness.as_ref(), root.id()).await.unwrap();
        let slots = live["nestedTools"].clone();
        assert_eq!(slots.as_array().map(Vec::len), Some(1));
        assert_eq!(
            slots[0],
            with_numbers_of(
                &slots[0],
                json!({
                    "callId": "c1/1",
                    "parentCallId": "c1",
                    "parentTaskId": 0,
                    "name": "slow",
                    "taskId": 0,
                    "arguments": {},
                    "status": "running",
                    "output": "working\n",
                    "details": { "step": 1 },
                }),
                &["parentTaskId", "taskId"]
            )
        );
        release.resolve(());
        submission.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        history.detach();
        let states = history.live();
        assert_eq!(start_order(&states), ["c1", "c1/1"]);
        assert!(ended_at(&states, "c1/1") < ended_at(&states, "c1"));
        assert_match_object(
            &as_json(&nested_result_of(&states, &nested.lock(), "c1/1")),
            &json!({ "structuredOutput": "slow done", "isError": false }),
        );
        // Slots name the call's task and, for a nested call, the calling one.
        let tasks = tool_tasks(harness.as_ref()).await;
        let (parent, child) = (&tasks[0], &tasks[1]);
        let nested_slot = slots_of(&states, "c1/1").into_iter().flatten().next();
        assert_match_object(
            &as_json(&nested_slot),
            &json!({ "taskId": child.id, "parentCallId": "c1", "parentTaskId": parent.id }),
        );
        let caller_slot = slots_of(&states, "c1")
            .into_iter()
            .flatten()
            .find(|slot| slot.task_id.is_some());
        assert_match_object(&as_json(&caller_slot), &json!({ "taskId": parent.id }));
        assert_eq!(live_doc(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_nested_calls_with_their_caller() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "hang",
                    execute(move |_args, _api, call_context| {
                        running.resolve(());
                        aborted(signal_of(&call_context))
                    }),
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    api.execute_tool("hang", json!({}), &call_context, None)
                        .await?;
                    empty()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        running.promise.await.unwrap();
        root.abort(&context(), None).await.unwrap();
        assert_eq!(
            status_of(&submission.wait(&context()).await.unwrap()),
            "unanswered"
        );
        let tasks = tool_tasks(harness.as_ref()).await;
        let (parent, child) = (&tasks[0], &tasks[1]);
        assert_match_object(
            &outcome(child).unwrap(),
            &json!({ "status": "aborted", "result": { "kind": "nested" } }),
        );
        assert_match_object(
            &outcome(parent).unwrap(),
            &json!({ "status": "aborted", "result": { "kind": "model" } }),
        );
        let live = live_doc(harness.as_ref(), root.id()).await.unwrap();
        assert_eq!(
            live.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["runFailure"]
        );
        assert_eq!(live["runFailure"]["reason"], "aborted");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_running_nested_call_when_its_caller_throws() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "hang",
                    execute(move |_args, _api, call_context| {
                        running.resolve(());
                        aborted(signal_of(&call_context))
                    }),
                ),
                None,
            );
        }
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let running = running.clone();
                        async move {
                            let _hang =
                                start_call(&api, "hang", json!({}), &call_context, None).await;
                            running.promise.await?;
                            Err(plain_error("caller failed"))
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce {
            harness,
            status,
            entries,
            ..
        } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(status, "done");
        let found = text(results(&entries).first());
        assert!(
            found.contains("caller failed"),
            "unexpected result {found:?}"
        );
        let child = &tool_tasks(harness.as_ref()).await[1];
        assert_match_object(
            &as_json(&child.state),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reattaches_a_replay_safe_caller_to_the_nested_calls_it_made_before_a_restart() {
        let (_directory, path) = sqlite_path("pi-durable-nested-");
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let blocked = deferred::<()>();
        let runs: Arc<AtomicUsize> = Arc::default();
        {
            let (blocked, runs) = (blocked.clone(), runs.clone());
            add_tool(
                &setup.registry,
                tool_with(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let (blocked, runs) = (blocked.clone(), runs.clone());
                        async move {
                            let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                            let first = api
                                .execute_tool("echo", json!({ "text": "a" }), &call_context, None)
                                .await?;
                            if run == 1 {
                                blocked.resolve(());
                                aborted::<()>(signal_of(&call_context)).await?;
                            }
                            // A call new to the rerun: its slot, after the reattached one's, is found and finishes.
                            let second = api
                                .execute_tool("echo", json!({ "text": "b" }), &call_context, None)
                                .await?;
                            text_output(format!(
                                "run {run}: {}, {}",
                                nested_text(Some(&first)),
                                nested_text(Some(&second))
                            ))
                        }
                    }),
                    |registration| registration.replay = Some(ToolReplay::Safe),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let opened = open_sqlite(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        blocked.promise.await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let opened = open_sqlite(&path, &setup).await;
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(echo.runs(), 2);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(text(results(&entries).first()), "run 2: echo a, echo b");
        let tasks = tool_tasks(opened.harness.as_ref()).await;
        assert_eq!(tasks.iter().filter(|task| is_nested(task)).count(), 2);
        assert_eq!(
            outcome(&tasks[1]).map(|outcome| outcome["result"]["kind"].clone()),
            Some(json!("nested"))
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn stops_only_the_wait_when_a_caller_cancels_it_the_call_runs_on_and_its_key_returns_its_result()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let cancel = Arc::new(AbortController::new());
        let release = deferred::<()>();
        let attempts: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let retry: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let (cancel, release) = (cancel.clone(), release.clone());
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |_args, _api, _call_context| {
                        let (cancel, release) = (cancel.clone(), release.clone());
                        async move {
                            cancel.abort(Some(plain_error("cancelled")));
                            release.promise.await?;
                            text_output("slow done")
                        }
                    }),
                ),
                None,
            );
        }
        {
            let (cancel, release, attempts, retry) = (
                cancel.clone(),
                release.clone(),
                attempts.clone(),
                retry.clone(),
            );
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let (cancel, release, attempts, retry) = (
                            cancel.clone(),
                            release.clone(),
                            attempts.clone(),
                            retry.clone(),
                        );
                        async move {
                            let cancelled = with_abort_signal(cancel.signal(), &call_context);
                            match api
                                .execute_tool("slow", json!({}), &cancelled, keyed("same"))
                                .await
                            {
                                Ok(_) => attempts.lock().push("first done"),
                                Err(_) => attempts.lock().push("first cancelled"),
                            }
                            release.resolve(());
                            *retry.lock() = Some(
                                api.execute_tool("slow", json!({}), &call_context, keyed("same"))
                                    .await?,
                            );
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(attempts.lock().clone(), ["first cancelled"]);
        assert_match_object(
            &as_json(&retry.lock().clone()),
            &json!({ "isError": false, "structuredOutput": "slow done" }),
        );
        assert_eq!(tool_tasks(harness.as_ref()).await.len(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn admits_one_nested_call_for_a_key_used_by_concurrent_calls() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let both: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let both = both.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let both = both.clone();
                        async move {
                            let (a, b) = futures::join!(
                                api.execute_tool(
                                    "echo",
                                    json!({ "text": "a" }),
                                    &call_context,
                                    keyed("k")
                                ),
                                api.execute_tool(
                                    "echo",
                                    json!({ "text": "a" }),
                                    &call_context,
                                    keyed("k")
                                ),
                            );
                            *both.lock() = vec![a?, b?];
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(echo.runs(), 1);
        let texts: Vec<String> = both
            .lock()
            .iter()
            .map(|result| nested_text(Some(result)))
            .collect();
        assert_eq!(texts, ["echo a", "echo a"]);
        assert_eq!(tool_tasks(harness.as_ref()).await.len(), 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_left_running_nested_calls_of_a_caller_interrupted_while_it_cleaned_them_up() {
        let (_directory, path) = sqlite_path("pi-durable-nested-");
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        let cleaning = deferred::<()>();
        let release = deferred::<()>();
        let hang_runs: Arc<AtomicUsize> = Arc::default();
        {
            let (running, cleaning, release, hang_runs) = (
                running.clone(),
                cleaning.clone(),
                release.clone(),
                hang_runs.clone(),
            );
            add_tool(
                &setup.registry,
                tool(
                    "hang",
                    execute(move |_args, api, call_context| {
                        let (running, cleaning, release) =
                            (running.clone(), cleaning.clone(), release.clone());
                        hang_runs.fetch_add(1, Ordering::SeqCst);
                        async move {
                            api.output(OutputChunk::Text("partial\n"), None)?;
                            api.details(json!({ "step": 1 }), &call_context).await?;
                            running.resolve(());
                            let _ = aborted::<()>(signal_of(&call_context)).await;
                            // The caller's cleanup waits for this abort; hold it there until the Harness closes.
                            cleaning.resolve(());
                            release.promise.await?;
                            Err(plain_error("aborted"))
                        }
                    }),
                ),
                None,
            );
        }
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let running = running.clone();
                        async move {
                            let _hang =
                                start_call(&api, "hang", json!({}), &call_context, None).await;
                            running.promise.await?;
                            text_output("returned early")
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let opened = open_sqlite(&path, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        cleaning.promise.await.unwrap();
        let closed = opened.harness.close(&context());
        release.resolve(());
        closed.await.unwrap();

        let opened = open_sqlite(&path, &setup).await;
        opened.harness.resume().unwrap();
        let settled = opened
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        assert_eq!(status_of(&settled), "done");
        opened.harness.wait_for_idle(&context()).await.unwrap();
        // The caller is replay-unsafe: it reports the interruption, and its cleanup aborts the nested call.
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let found = results(&entries);
        let result = found.first();
        assert_match_object(
            &as_json(&result),
            &json!({ "toolCallId": "c1", "isError": true }),
        );
        let found_text = text(result);
        assert!(
            found_text.contains("Tool batch was interrupted"),
            "unexpected result {found_text:?}"
        );
        let child = &tool_tasks(opened.harness.as_ref()).await[1];
        assert_match_object(
            &as_json(&child.state),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        assert_eq!(hang_runs.load(Ordering::SeqCst), 1);
        assert_eq!(
            live_doc(opened.harness.as_ref(), opened.root.id()).await,
            Some(json!({}))
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_a_nested_call_whose_admission_was_still_committing_when_its_caller_returned() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, echo_tool().registration, None);
        add_tool(
            &setup.registry,
            tool(
                "hang",
                execute(|_args, _api, call_context| aborted(signal_of(&call_context))),
            ),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    api.execute_tool(
                        "echo",
                        json!({ "text": "warm" }),
                        &call_context,
                        keyed("warm"),
                    )
                    .await?;
                    let _late =
                        start_call(&api, "hang", json!({}), &call_context, keyed("late")).await;
                    empty()
                }),
            ),
            None,
        );
        let RunOnce {
            harness,
            root,
            status,
            ..
        } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(status, "done");
        let late = tool_tasks(harness.as_ref())
            .await
            .into_iter()
            .find(|task| is_nested(task) && task.input["call"]["name"] == "hang")
            .expect("the late nested call's task");
        assert_match_object(
            &as_json(&late.state),
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        assert_eq!(live_doc(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn aborts_every_left_running_nested_call_before_waiting_for_any() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let b_aborted = deferred::<()>();
        let started_a = deferred::<()>();
        let started_b = deferred::<()>();
        // A only stops once B was told to stop.
        {
            let (started_a, b_aborted) = (started_a.clone(), b_aborted.clone());
            add_tool(
                &setup.registry,
                tool(
                    "a",
                    execute(move |_args, _api, _call_context| {
                        let (started_a, b_aborted) = (started_a.clone(), b_aborted.clone());
                        async move {
                            started_a.resolve(());
                            b_aborted.promise.await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        {
            let (started_b, b_aborted) = (started_b.clone(), b_aborted.clone());
            add_tool(
                &setup.registry,
                tool(
                    "b",
                    execute(move |_args, _api, call_context| {
                        let (started_b, b_aborted) = (started_b.clone(), b_aborted.clone());
                        async move {
                            started_b.resolve(());
                            let _ = aborted::<()>(signal_of(&call_context)).await;
                            b_aborted.resolve(());
                            Err(plain_error("aborted"))
                        }
                    }),
                ),
                None,
            );
        }
        {
            let (started_a, started_b) = (started_a.clone(), started_b.clone());
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let (started_a, started_b) = (started_a.clone(), started_b.clone());
                        async move {
                            let _a =
                                start_call(&api, "a", json!({}), &call_context, keyed("a")).await;
                            let _b =
                                start_call(&api, "b", json!({}), &call_context, keyed("b")).await;
                            let (a, b) = futures::join!(started_a.promise, started_b.promise);
                            a?;
                            b?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce {
            harness, status, ..
        } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_eq!(status, "done");
        let statuses: Vec<JsonValue> = tool_tasks(harness.as_ref())
            .await
            .iter()
            .filter(|task| is_nested(task))
            .map(|task| as_json(&task.state)["status"].clone())
            .collect();
        assert_eq!(statuses, [json!("terminal"), json!("terminal")]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_explicit_keys_that_are_empty_have_a_slash_are_proto_or_are_positive_integers()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, echo_tool().registration, None);
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let errors = errors.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let errors = errors.clone();
                        async move {
                            for key in ["", "a/b", "__proto__", "7"] {
                                if let Err(error) = api
                                    .execute_tool("echo", json!({}), &call_context, keyed(key))
                                    .await
                                {
                                    errors.lock().push(message(&error));
                                }
                            }
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        let rule = r#"must be non-empty, without "/", not "__proto__", and not a positive integer"#;
        assert_eq!(
            errors.lock().clone(),
            [
                format!(r#"Nested call key "" {rule}"#),
                format!(r#"Nested call key "a/b" {rule}"#),
                format!(r#"Nested call key "__proto__" {rule}"#),
                format!(r#"Nested call key "7" {rule}"#),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_nested_calls_of_nested_calls_and_ends_them_children_first() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        add_tool(
            &setup.registry,
            tool(
                "inner",
                execute(|_args, api, call_context| async move {
                    let result = api
                        .execute_tool("echo", json!({ "text": "deep" }), &call_context, keyed("x"))
                        .await?;
                    text_output(nested_text(Some(&result)))
                }),
            ),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "outer",
                execute(|_args, api, call_context| async move {
                    let result = api
                        .execute_tool("inner", json!({}), &call_context, None)
                        .await?;
                    text_output(nested_text(Some(&result)))
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call1("outer"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        history.detach();
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(text(results(&entries).first()), "echo deep");
        let tasks = tool_tasks(harness.as_ref()).await;
        let (outer, inner, deep) = (&tasks[0], &tasks[1], &tasks[2]);
        assert_eq!([inner.owner, deep.owner], [Some(outer.id), Some(inner.id)]);
        let states = history.live();
        assert_eq!(start_order(&states), ["c1", "c1/1", "c1/1/x"]);
        assert_match_object(
            &as_json(&slots_of(&states, "c1/1/x").into_iter().flatten().next()),
            &json!({ "parentCallId": "c1/1" }),
        );
        // Children end first.
        assert!(ended_at(&states, "c1/1/x") < ended_at(&states, "c1/1"));
        assert!(ended_at(&states, "c1/1") < ended_at(&states, "c1"));
        assert_eq!(live_doc(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_the_output_of_several_running_nested_calls_and_shows_them_to_a_late_subscriber()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let release = deferred::<()>();
        let running = [deferred::<()>(), deferred::<()>()];
        let wrote = [deferred::<()>(), deferred::<()>()];
        {
            let (release, running, wrote) = (release.clone(), running.clone(), wrote.clone());
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |args, api, call_context| {
                        let (release, running, wrote) =
                            (release.clone(), running.clone(), wrote.clone());
                        async move {
                            let name = text_arg(&args);
                            let index = usize::from(name == "two");
                            running[index].resolve(());
                            wrote[index].promise.clone().await?;
                            api.output(OutputChunk::Text(&format!("{name}\n")), None)?;
                            api.details(json!({ "name": name }), &call_context).await?;
                            release.promise.await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    let (one, two) = futures::join!(
                        api.execute_tool("slow", json!({ "text": "one" }), &call_context, None),
                        api.execute_tool("slow", json!({ "text": "two" }), &call_context, None),
                    );
                    one?;
                    two?;
                    empty()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let (one, two) = futures::join!(running[0].promise.clone(), running[1].promise.clone());
        one.unwrap();
        two.unwrap();
        let watch = root.watch(&context(), None).await.unwrap();
        fn nested_of(view: &ConversationView) -> Vec<JsonValue> {
            view.docs
                .get("pi.live")
                .and_then(|live| live.to_value().get("nestedTools").cloned())
                .and_then(|slots| slots.as_array().cloned())
                .unwrap_or_default()
        }
        let initial: Vec<(JsonValue, JsonValue)> = nested_of(&watch.value())
            .iter()
            .map(|slot| (slot["callId"].clone(), slot["status"].clone()))
            .collect();
        assert_eq!(
            initial,
            [
                (json!("c1/1"), json!("running")),
                (json!("c1/2"), json!("running")),
            ]
        );
        // Each value's operations rebuild the next one, the late subscriber's starting value included.
        let replayed = Arc::new(Mutex::new(Json::from(watch.value())));
        let mismatches: Arc<AtomicUsize> = Arc::default();
        type Outputs = Vec<(Option<String>, Option<String>)>;
        let outputs: Arc<Mutex<Outputs>> = Arc::default();
        {
            let (replayed, mismatches, outputs) =
                (replayed.clone(), mismatches.clone(), outputs.clone());
            watch
                .start(Arc::new(on_value(
                    move |call: ValueCall<ConversationView>, _context| {
                        let mut replayed = replayed.lock();
                        *replayed = apply_immutable(&replayed, &call.ops).unwrap();
                        if pi_js::stringify(&replayed.to_value())
                            != pi_js::stringify(&as_json(&call.value))
                        {
                            mismatches.fetch_add(1, Ordering::SeqCst);
                        }
                        let slots = nested_of(&call.value);
                        let output = |index: usize| {
                            slots
                                .get(index)
                                .and_then(|slot| slot.get("output"))
                                .and_then(JsonValue::as_str)
                                .map(str::to_owned)
                        };
                        outputs.lock().push((output(0), output(1)));
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        let last = {
            let outputs = outputs.clone();
            move || outputs.lock().last().cloned()
        };
        // The second slot writes first, so a wrong slot index in the update path would show.
        wrote[1].resolve(());
        wait_for(
            || last().and_then(|(_, two)| two).as_deref() == Some("two\n"),
            None,
        )
        .await;
        assert_eq!(last(), Some((None, Some("two\n".to_owned()))));
        wrote[0].resolve(());
        wait_for(
            || last().and_then(|(one, _)| one).as_deref() == Some("one\n"),
            None,
        )
        .await;
        assert_eq!(
            last(),
            Some((Some("one\n".to_owned()), Some("two\n".to_owned())))
        );
        release.resolve(());
        submission.wait(&context()).await.unwrap();
        watch.stop().await;
        assert_eq!(mismatches.load(Ordering::SeqCst), 0);
        harness.close(&context()).await.unwrap();
    }

    /// `chatty`: output, a diagnostic and details, then `running` and `then`.
    fn chatty(
        running: &crate::task_support::Deferred<()>,
        then: impl Fn(Context) -> BoxFuture<'static, Result<ToolReturn, AbortReason>>
        + Send
        + Sync
        + 'static,
    ) -> ToolRegistration {
        let running = running.clone();
        let then = Arc::new(then);
        tool(
            "chatty",
            execute(move |_args, api, call_context| {
                let (running, then) = (running.clone(), then.clone());
                async move {
                    api.output(OutputChunk::Text("line\n"), None)?;
                    api.diagnostic(
                        serde_json::from_value::<ToolDiagnostic>(
                            json!({ "severity": "info", "message": "note" }),
                        )
                        .unwrap(),
                    )?;
                    api.details(json!({ "step": 1 }), &call_context).await?;
                    running.resolve(());
                    then(call_context).await
                }
            }),
        )
    }

    fn quiet() -> Option<ExecuteToolOptions> {
        Some(ExecuteToolOptions {
            key: None,
            progress: Some(false),
        })
    }

    #[tokio::test]
    async fn commits_only_the_status_of_a_nested_call_made_with_progress_false_and_keeps_its_output_in_the_result()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        let release = deferred::<()>();
        {
            let release = release.clone();
            add_tool(
                &setup.registry,
                chatty(&running, move |_call_context| {
                    let release = release.clone();
                    async move {
                        release.promise.await?;
                        empty()
                    }
                    .boxed()
                }),
                None,
            );
        }
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let result = result.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let result = result.clone();
                        async move {
                            *result.lock() = Some(
                                api.execute_tool("chatty", json!({}), &call_context, quiet())
                                    .await?,
                            );
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        // `details()` resolved before this, so a progress commit would have landed already.
        running.promise.await.unwrap();
        let live = live_doc(harness.as_ref(), root.id()).await.unwrap();
        let slot = &live["nestedTools"][0];
        assert_eq!(
            *slot,
            with_numbers_of(
                slot,
                json!({
                    "callId": "c1/1",
                    "parentCallId": "c1",
                    "parentTaskId": 0,
                    "name": "chatty",
                    "taskId": 0,
                    "arguments": {},
                    "status": "running",
                }),
                &["parentTaskId", "taskId"]
            )
        );
        release.resolve(());
        submission.wait(&context()).await.unwrap();
        assert_match_object(
            &as_json(&result.lock().clone()),
            &json!({
                "structuredOutput": "line\n",
                "details": { "step": 1 },
                "diagnostics": [{ "severity": "info", "message": "note" }],
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn loses_the_running_output_of_a_nested_call_made_with_progress_false_when_it_is_aborted()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let running = deferred::<()>();
        add_tool(
            &setup.registry,
            chatty(&running, |call_context| {
                aborted(signal_of(&call_context)).boxed()
            }),
            None,
        );
        {
            let running = running.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let running = running.clone();
                        async move {
                            let _chatty =
                                start_call(&api, "chatty", json!({}), &call_context, quiet()).await;
                            running.promise.await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let nested = nested_results(harness.as_ref());
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        history.detach();
        // The abort's result is built from the slot, which never got the output.
        let result =
            nested_result_of(&history.live(), &nested.lock(), "c1/1").expect("a nested result");
        let json = as_json(&result);
        assert_match_object(&json, &json!({ "isError": true }));
        assert!(json.get("structuredOutput").is_none());
        assert!(json.get("details").is_none());
        let codes: Vec<Option<String>> = result
            .diagnostics
            .iter()
            .map(|diagnostic| diagnostic.code.clone())
            .collect();
        assert_eq!(codes, [Some("aborted".to_owned())]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn shows_a_nested_call_s_arguments_in_its_slot_as_made_then_unbounded_as_it_runs_with_them()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let hook_entered = deferred::<()>();
        let hook_release = deferred::<()>();
        let running = deferred::<()>();
        let release = deferred::<()>();
        let large = "x".repeat(64 * 1024);
        {
            let (running, release) = (running.clone(), release.clone());
            add_tool(
                &setup.registry,
                tool(
                    "slow",
                    execute(move |_args, _api, _call_context| {
                        let (running, release) = (running.clone(), release.clone());
                        async move {
                            running.resolve(());
                            release.promise.await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        {
            let (hook_entered, hook_release, large) =
                (hook_entered.clone(), hook_release.clone(), large.clone());
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(move |hook_call, _api, _context| {
                        let (hook_entered, hook_release, large) =
                            (hook_entered.clone(), hook_release.clone(), large.clone());
                        async move {
                            if hook_call.parent.is_none() {
                                return Ok(None);
                            }
                            hook_entered.resolve(());
                            hook_release.promise.await?;
                            let JsonValue::Object(arguments) = json!({ "text": large }) else {
                                unreachable!()
                            };
                            Ok(Some(BeforeToolDecision {
                                arguments: Some(arguments),
                                ..BeforeToolDecision::default()
                            }))
                        }
                        .boxed()
                    })),
                    after_tool: None,
                },
                None,
            );
        }
        add_tool(
            &setup.registry,
            tool(
                "batch",
                execute(|_args, api, call_context| async move {
                    api.execute_tool("slow", json!({ "text": "asked" }), &call_context, None)
                        .await?;
                    empty()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        let slot = || {
            let harness = harness.clone();
            let id = root.id();
            async move { live_doc(harness.as_ref(), id).await.unwrap()["nestedTools"][0].clone() }
        };
        hook_entered.promise.await.unwrap();
        assert_match_object(
            &slot().await,
            &json!({ "status": "pending", "arguments": { "text": "asked" } }),
        );
        hook_release.resolve(());
        running.promise.await.unwrap();
        assert_match_object(
            &slot().await,
            &json!({ "status": "running", "arguments": { "text": large } }),
        );
        release.resolve(());
        submission.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        // The slot showed the arguments the call runs with; the task input keeps the ones it was made with.
        let nested = tool_tasks(harness.as_ref())
            .await
            .into_iter()
            .find(is_nested)
            .expect("a nested task");
        assert_match_object(
            &nested.input,
            &json!({ "call": { "arguments": { "text": "asked" } } }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_a_nested_call_whose_repaired_arguments_set_an_optional_property_to_undefined() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let seen = seen.clone();
            add_tool(
                &setup.registry,
                tool_with(
                    "repaired",
                    execute(move |args, _api, _call_context| {
                        seen.lock().push(args);
                        async { empty() }
                    }),
                    // `{ text: undefined }`: JSON has no undefined member.
                    |registration| {
                        registration.prepare_arguments = Some(Arc::new(|_| Ok(json!({}))));
                    },
                ),
                None,
            );
        }
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let result = result.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let result = result.clone();
                        async move {
                            *result.lock() = Some(
                                api.execute_tool(
                                    "repaired",
                                    json!({ "text": "x" }),
                                    &call_context,
                                    None,
                                )
                                .await?,
                            );
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_match_object(
            &as_json(&result.lock().clone()),
            &json!({ "isError": false }),
        );
        assert_eq!(seen.lock().clone(), [json!({})]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn finds_each_nested_call_s_slot_after_slots_in_the_middle_were_removed() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(&setup.registry, echo_tool().registration, None);
        add_tool(
            &setup.registry,
            tool(
                "inner",
                execute(|_args, api, call_context| async move {
                    api.execute_tool("echo", json!({ "text": "m1" }), &call_context, None)
                        .await?;
                    api.execute_tool("echo", json!({ "text": "m2" }), &call_context, None)
                        .await?;
                    empty()
                }),
            ),
            None,
        );
        let before = deferred::<()>();
        let checked = deferred::<()>();
        let slots: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let (before, checked, slots) = (before.clone(), checked.clone(), slots.clone());
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let (before, checked, slots) =
                            (before.clone(), checked.clone(), slots.clone());
                        async move {
                            api.execute_tool("echo", json!({ "text": "n1" }), &call_context, None)
                                .await?;
                            // n2 makes m1 and m2 and settles, which removes them from between n2 and n3.
                            api.execute_tool("inner", json!({}), &call_context, None)
                                .await?;
                            api.execute_tool("echo", json!({ "text": "n3" }), &call_context, None)
                                .await?;
                            api.execute_tool("echo", json!({ "text": "n4" }), &call_context, None)
                                .await?;
                            let live = api
                                .snapshot(
                                    &LIVE_DOC.erased(),
                                    DocArgs::owned(api.conversation_id()),
                                    &call_context,
                                )
                                .await?
                                .map(|value| value.to_value());
                            *slots.lock() = live
                                .and_then(|live| live.get("nestedTools").cloned())
                                .and_then(|slots| slots.as_array().cloned())
                                .unwrap_or_default()
                                .iter()
                                .map(|slot| {
                                    let mut picked = Map::new();
                                    for key in ["callId", "status", "summary"] {
                                        if let Some(value) = slot.get(key) {
                                            picked.insert(key.to_owned(), value.clone());
                                        }
                                    }
                                    JsonValue::Object(picked)
                                })
                                .collect();
                            before.resolve(());
                            checked.promise.await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        before.promise.await.unwrap();
        let slots = slots.lock().clone();
        let call_ids: Vec<&str> = slots
            .iter()
            .map(|slot| slot["callId"].as_str().unwrap_or(""))
            .collect();
        assert_eq!(call_ids, ["c1/1", "c1/2", "c1/3", "c1/4"]);
        for slot in &slots {
            any_numbers(&slot["summary"], &["durationMs"]);
            assert_eq!(
                *slot,
                json!({
                    "callId": slot["callId"],
                    "status": "done",
                    "summary": { "isError": false, "durationMs": slot["summary"]["durationMs"] },
                })
            );
        }
        checked.resolve(());
        submission.wait(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gives_callers_a_result_with_its_task_id_and_only_diagnostics_for_a_nested_call_the_scheduler_faulted()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        // Details that are not JSON make the result commit throw, so the task faults and stores no result. Rust has
        // no bigint: details nested past the depth limit fail the commit the same way.
        add_tool(
            &setup.registry,
            tool(
                "echo",
                execute(|_args, _api, _call_context| async {
                    let mut details = json!({ "count": 1 });
                    for _ in 0..=pi_js::depth::MAX_DEPTH {
                        details = json!([details]);
                    }
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        details: Some(details),
                        ..ToolExecutionResult::default()
                    }))
                }),
            ),
            None,
        );
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let result = result.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let result = result.clone();
                        async move {
                            *result.lock() = Some(
                                api.execute_tool(
                                    "echo",
                                    json!({ "text": "a" }),
                                    &call_context,
                                    None,
                                )
                                .await?,
                            );
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let child = &tool_tasks(harness.as_ref()).await[1];
        assert_match_object(
            &as_json(&child.state),
            &json!({ "status": "terminal", "outcome": { "status": "faulted" } }),
        );
        let result = as_json(&result.lock().clone().expect("a nested result"));
        let diagnostic_message = result["diagnostics"][0]["message"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        assert!(
            diagnostic_message.contains("Tool echo failed"),
            "unexpected message {diagnostic_message:?}"
        );
        assert_eq!(
            result,
            json!({
                "taskId": child.id,
                "isError": true,
                "diagnostics": [{ "severity": "error", "code": "faulted", "message": diagnostic_message }],
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn gives_callers_what_a_schema_less_tool_streamed_before_it_threw() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_tool(
            &setup.registry,
            tool(
                "fails",
                execute(|_args, api, _call_context| async move {
                    api.output(OutputChunk::Text("half way\n"), None)?;
                    Err(plain_error("broke"))
                }),
            ),
            None,
        );
        let result: Arc<Mutex<Option<NestedToolExecutionResult>>> = Arc::default();
        {
            let result = result.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let result = result.clone();
                        async move {
                            *result.lock() = Some(
                                api.execute_tool("fails", json!({}), &call_context, None)
                                    .await?,
                            );
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        let RunOnce { harness, .. } = run_once(&setup, vec![call1("batch"), done()]).await;
        assert_match_object(
            &as_json(&result.lock().clone()),
            &json!({
                "isError": true,
                "structuredOutput": "half way\n",
                "diagnostics": [{ "code": "tool_error", "message": "broke" }],
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn shows_a_finished_nested_call_as_a_done_slot_with_its_summary_until_its_caller_settles()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let release = deferred::<()>();
        let checked = deferred::<()>();
        // Diagnostics win over output for the error text, which is cut to 500 characters.
        add_tool(
            &setup.registry,
            tool(
                "verbose",
                execute(|_args, _api, _call_context| async {
                    result_of(json!({
                        "output": [{ "type": "text", "text": "ignored" }],
                        "isError": true,
                        "diagnostics": [{ "severity": "error", "message": "e".repeat(600) }],
                    }))
                }),
            ),
            None,
        );
        add_tool(&setup.registry, echo_tool().registration, None);
        add_tool(
            &setup.registry,
            tool(
                "paid",
                execute(|_args, _api, _call_context| async {
                    result_of(json!({ "usage": usage() }))
                }),
            ),
            None,
        );
        // An error with mixed content: programs get the list, the summary its text.
        add_tool(
            &setup.registry,
            tool(
                "broken",
                execute(|_args, _api, _call_context| async {
                    result_of(json!({
                        "output": [
                            { "type": "text", "text": "bad image" },
                            { "type": "image", "data": "AAAA", "mimeType": "image/png" },
                        ],
                        "isError": true,
                    }))
                }),
            ),
            None,
        );
        {
            let (release, checked) = (release.clone(), checked.clone());
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    execute(move |_args, api, call_context| {
                        let (release, checked) = (release.clone(), checked.clone());
                        async move {
                            for (name, args) in [
                                ("echo", json!({ "text": "a" })),
                                ("missing", json!({})),
                                ("paid", json!({})),
                                ("broken", json!({})),
                                ("verbose", json!({})),
                            ] {
                                api.execute_tool(name, args, &call_context, None).await?;
                            }
                            checked.resolve(());
                            release.promise.await?;
                            empty()
                        }
                    }),
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![call1("batch"), done()]);
        let OpenedChat { harness, root } = open_memory(&setup).await;
        let submission = root.submit(input("go"), &context()).await.unwrap();
        checked.promise.await.unwrap();
        let live = live_doc(harness.as_ref(), root.id()).await.unwrap();
        let slots = live["nestedTools"].as_array().cloned().unwrap_or_default();
        let picked: Vec<JsonValue> = slots
            .iter()
            .map(|slot| {
                any_numbers(&slot["summary"], &["durationMs"]);
                json!({ "callId": slot["callId"], "status": slot["status"], "summary": slot["summary"] })
            })
            .collect();
        let duration = |index: usize| picked[index]["summary"]["durationMs"].clone();
        assert_eq!(picked.len(), 5);
        assert_eq!(
            picked,
            [
                json!({ "callId": "c1/1", "status": "done", "summary": { "isError": false, "durationMs": duration(0) } }),
                json!({
                    "callId": "c1/2",
                    "status": "done",
                    "summary": { "isError": true, "durationMs": duration(1), "error": "Tool missing is not available" },
                }),
                json!({
                    "callId": "c1/3",
                    "status": "done",
                    "summary": { "isError": false, "durationMs": duration(2), "usage": usage() },
                }),
                json!({
                    "callId": "c1/4",
                    "status": "done",
                    "summary": { "isError": true, "durationMs": duration(3), "error": "bad image" },
                }),
                json!({
                    "callId": "c1/5",
                    "status": "done",
                    "summary": { "isError": true, "durationMs": duration(4), "error": "e".repeat(500) },
                }),
            ]
        );
        release.resolve(());
        submission.wait(&context()).await.unwrap();
        assert_eq!(live_doc(harness.as_ref(), root.id()).await, Some(json!({})));
        harness.close(&context()).await.unwrap();
    }

    #[test]
    fn migrates_version_1_tool_task_input_to_a_model_issued_call() {
        let migrate = TOOL_TASK.definition.migrate.clone().unwrap();
        let migrated = migrate(
            json!({ "assistant": 3, "callId": "c1" }),
            json!({ "phase": "call" }),
            1,
        )
        .unwrap();
        assert_eq!(
            json!({ "input": as_json(&migrated.input), "checkpoint": as_json(&migrated.checkpoint) }),
            json!({
                "input": { "kind": "model", "assistant": 3, "callId": "c1" },
                "checkpoint": { "phase": "call" },
            })
        );
    }

    // #11043
    #[test]
    fn keeps_version_2_tool_task_input_as_it_is() {
        let migrate = TOOL_TASK.definition.migrate.clone().unwrap();
        let model = json!({ "kind": "model", "assistant": 3, "callId": "c1" });
        let nested = json!({
            "kind": "nested",
            "parent": 7,
            "parentCallId": "c1",
            "key": "k",
            "call": { "type": "toolCall", "id": "c1/k", "name": "echo", "arguments": {} },
        });
        assert_eq!(
            as_json(
                &migrate(model.clone(), json!({ "phase": "call" }), 2)
                    .unwrap()
                    .input
            ),
            model
        );
        assert_eq!(
            as_json(
                &migrate(nested.clone(), json!({ "phase": "call" }), 2)
                    .unwrap()
                    .input
            ),
            nested
        );
    }
}

mod tool_task_version_1_and_2_records {
    use super::*;

    /// Store a live tool task for call `c1` of an assistant entry, close, and rewrite its record as `version` stored
    /// it, with `checkpoint`: version 1 had `{ assistant, callId }` input, version 2 added `kind`. Returns the storage
    /// directory, path and the task ID.
    async fn store_version(
        setup: &ChatSetup,
        checkpoint: JsonValue,
        version: u32,
    ) -> (TempDir, PathBuf, TaskId) {
        let (directory, path) = sqlite_path("pi-durable-tool-v1-");
        // No submission, so the Harness never starts scheduling and the task stays pending.
        let OpenedChat { harness, root } = open_sqlite(&path, setup).await;
        let root_id = root.id();
        let id = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let mut draft = EntryDraft::new(ASSISTANT_ENTRY.kind.clone());
                let message = call_message("echo", json!({ "text": "old" }), "c1");
                draft.model = Some(vec![Message::Assistant(message)]);
                let entry = tx.append_entry(root_id, draft).await?;
                tx.create_task(
                    &*TOOL_TASK,
                    json!({ "kind": "model", "assistant": entry.id, "callId": "c1" }),
                    TaskOptions {
                        conversation_id: Some(root_id),
                        ..TaskOptions::new(TaskOwnership::Conversation)
                    },
                )
                .await
            }
            .boxed()
        })
        .await;
        harness.close(&context()).await.unwrap();
        let storage = open_node_sqlite_storage(&path, Default::default())
            .await
            .unwrap();
        let record = storage
            .task(id, &context())
            .await
            .unwrap()
            .expect("the stored task");
        let mut stored = as_json(&record);
        if version == 1 {
            stored["input"]
                .as_object_mut()
                .expect("an object input")
                .shift_remove("kind");
        }
        stored["version"] = json!(version);
        stored["state"]["checkpoint"] = checkpoint;
        let record: TaskRecord = serde_json::from_value(stored).unwrap();
        commit_writes(
            &storage,
            vec![StorageWrite::Task {
                value: Box::new(record),
            }],
            &context(),
        )
        .await
        .unwrap();
        storage.close(&context()).await.unwrap();
        (directory, path, id)
    }

    #[tokio::test]
    async fn migrates_a_pending_version_1_task_and_runs_it_as_a_model_issued_call() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let (_directory, path, id) = store_version(&setup, json!({ "phase": "call" }), 1).await;
        let OpenedChat { harness, root } = open_sqlite(&path, &setup).await;
        assert_eq!(
            harness
                .get_task(id, &context())
                .await
                .unwrap()
                .map(|task| task.version),
            Some(1)
        );
        harness.resume().unwrap();
        let settled = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(settled.version, 4);
        assert_match_object(&settled.input, &json!({ "kind": "model", "callId": "c1" }));
        assert_match_object(
            &as_json(&settled.state)["outcome"],
            &json!({ "status": "completed", "result": { "kind": "model" } }),
        );
        assert_eq!(echo.runs(), 1);
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let found = results(&entries);
        let result = &found[0];
        assert_eq!(
            (result.tool_call_id.as_str(), text(Some(result)).as_str()),
            ("c1", "echo old")
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn migrates_a_version_1_task_interrupted_after_intent_and_settles_it_interrupted() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let intent =
            json!({ "phase": "execute", "arguments": { "text": "old" }, "replay": "unsafe" });
        let (_directory, path, id) = store_version(&setup, intent, 1).await;
        let OpenedChat { harness, root } = open_sqlite(&path, &setup).await;
        harness.resume().unwrap();
        let settled = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(settled.version, 4);
        assert_match_object(
            &as_json(&settled.state)["outcome"],
            &json!({ "status": "failed", "result": { "kind": "model" } }),
        );
        assert_eq!(echo.runs(), 0);
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let found = results(&entries);
        let result = found.first();
        assert_match_object(
            &as_json(&result),
            &json!({ "toolCallId": "c1", "isError": true }),
        );
        let found_text = text(result);
        assert!(
            found_text.contains("Tool echo was interrupted"),
            "unexpected result {found_text:?}"
        );
        harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn reserves_a_stored_version_2_task_under_version_4_and_runs_it_as_a_model_issued_call() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let echo = echo_tool();
        add_tool(&setup.registry, echo.registration.clone(), None);
        let (_directory, path, id) = store_version(&setup, json!({ "phase": "call" }), 2).await;
        let OpenedChat { harness, root } = open_sqlite(&path, &setup).await;
        assert_eq!(
            harness
                .get_task(id, &context())
                .await
                .unwrap()
                .map(|task| task.version),
            Some(2)
        );
        harness.resume().unwrap();
        let settled = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(settled.version, 4);
        any_numbers(&settled.input, &["assistant"]);
        assert_eq!(
            settled.input,
            json!({ "kind": "model", "assistant": settled.input["assistant"], "callId": "c1" })
        );
        assert_match_object(
            &as_json(&settled.state)["outcome"],
            &json!({ "status": "completed", "result": { "kind": "model" } }),
        );
        assert_eq!(echo.runs(), 1);
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let found = results(&entries);
        let result = &found[0];
        assert_eq!(
            (result.tool_call_id.as_str(), text(Some(result)).as_str()),
            ("c1", "echo old")
        );
        harness.close(&context()).await.unwrap();
    }
}
