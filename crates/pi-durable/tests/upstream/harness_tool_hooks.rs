//! Port of packages/durable/test/harness-tool-hooks.test.ts at upstream 0b251093e.
//!
//! `afterTool` runs on every result a tool task writes, also those the Harness decides without executing the tool
//! (#11043).
//!
//! Deviations from upstream:
//! - `kill()`'s storage is [`Killable`], a `Storage` that delegates to the SQLite storage and, once killed, leaves every
//!   later call pending forever, as upstream's `Proxy` does. `publishing` always delegates: upstream's SQLite storage
//!   has no `publishing`, so the `Proxy` leaves it out.
//! - Temporary directories are `tempfile` directories, removed when the test ends; the storages of killed Harnesses
//!   are closed at the end of each test that kills one (upstream's `afterEach`).
//! - Tool results, diagnostics, and documents are compared as their JSON, so `undefined` is an absent member or
//!   `null` in a list.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use chord::context::Context;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{
    AssistantContent, AssistantMessage, Message, StopReason, TextContent, TextOrImageContent,
    ToolResultMessage,
};
use pi_durable::entries::{RESET_ENTRY, TOOL_RESULT_ENTRY};
use pi_durable::harness::define::define_tool;
use pi_durable::harness::live::LIVE_DOC;
use pi_durable::harness::tool::TOOL_TASK;
use pi_durable::harness::types::{
    AgentChange, BeforeToolDecision, Conversation, Harness, NestedToolExecutionResult,
    SubmissionDraft, ToolControl, ToolExecutionResult, ToolHookCall, ToolHooks, ToolRegistration,
    ToolReturn, ToolsChange,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    CommitResult, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocArgs,
    DocumentAddress, DocumentPoint, DocumentQuery, DocumentRecord, EntryId, EntryQuery,
    EntryRecord, HeadMarker, Page, ROOT_CONVERSATION_ID, Seq, Storage, StorageWrite,
    StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId,
    TaskQuery, TaskRecord,
};
use pi_js::AbortReason;
use pi_schema::builders::{bool, obj, opt, str};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat, wait_for,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::session_support::{assert_match_object, context, message, plain_error};
use crate::task_support::{Deferred, aborted, deferred};

/// A Storage that delegates to `inner` until killed, and leaves every call made after that pending forever.
struct Killable {
    inner: Arc<dyn Storage>,
    dead: AtomicBool,
}

impl Killable {
    async fn alive(&self) {
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Storage for Killable {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        call_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.alive().await;
        self.inner.commit(batches, receive, call_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        call_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, call_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.alive().await;
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.alive().await;
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.alive().await;
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.alive().await;
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
        self.alive().await;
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
        self.alive().await;
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.alive().await;
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.alive().await;
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
        self.alive().await;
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
        self.alive().await;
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
        self.alive().await;
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.alive().await;
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.alive().await;
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, call_context: &Context) -> Result<(), AbortReason> {
        self.alive().await;
        self.inner.close(call_context).await
    }
}

/// A SQLite file in a temporary directory, and the storages of the Harnesses killed over it.
struct Sqlite {
    _directory: tempfile::TempDir,
    path: PathBuf,
    /// Storages of killed Harnesses, never closed by them: closed by [`Sqlite::cleanup`].
    killed: Arc<Mutex<Vec<Arc<dyn Storage>>>>,
}

impl Sqlite {
    /// Upstream's `afterEach`: close the storages of killed Harnesses.
    async fn cleanup(self) {
        let killed: Vec<_> = self.killed.lock().drain(..).collect();
        for storage in killed {
            let _ = storage.close(&context()).await;
        }
    }
}

fn sqlite_path() -> Sqlite {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-tool-hooks-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("session.sqlite");
    Sqlite {
        _directory: directory,
        path,
        killed: Arc::default(),
    }
}

/// A chat [`open`] opened, with its `kill()`.
struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    storage: Arc<Killable>,
    killed: Arc<Mutex<Vec<Arc<dyn Storage>>>>,
}

impl Opened {
    /// Simulate a crash: every later storage call hangs.
    fn kill(&self) {
        self.storage.dead.store(true, Ordering::SeqCst);
        self.killed.lock().push(self.storage.inner.clone());
    }
}

/// Open a chat over the SQLite file of `sqlite`; `kill()` simulates a crash: every later storage call hangs.
async fn open(sqlite: &Sqlite, setup: &ChatSetup) -> Opened {
    let inner: Arc<dyn Storage> = Arc::new(
        open_node_sqlite_storage(&sqlite.path, Default::default())
            .await
            .expect("the storage opens"),
    );
    let storage = Arc::new(Killable {
        inner,
        dead: AtomicBool::new(false),
    });
    let opened = open_chat(storage.clone(), setup, OpenChatOptions::default())
        .await
        .unwrap();
    opened.harness.resume().unwrap();
    Opened {
        harness: opened.harness,
        root: opened.root,
        storage,
        killed: sqlite.killed.clone(),
    }
}

/// Let deferred progress commits (`persistWithinMs: 0`) reach Storage before a crash.
async fn stored() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

fn parameters() -> JsonValue {
    obj([("text", opt(str()).into())]).into_value()
}

type Execute = pi_durable::harness::types::ToolExecute;

fn tool(
    name: &str,
    execute: Execute,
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

/// An `execute` that returns `result`.
fn returning(result: JsonValue) -> Execute {
    let result: ToolExecutionResult = serde_json::from_value(result).expect("a tool result");
    Arc::new(move |_, _, _| {
        let result = result.clone();
        async move { Ok(ToolReturn::Result(result)) }.boxed()
    })
}

fn no_extra(_: &mut ToolRegistration) {}

fn calls(list: &[(&str, JsonValue, &str)]) -> FauxResponseStep {
    calls_message(list).into()
}

fn calls_message(list: &[(&str, JsonValue, &str)]) -> AssistantMessage {
    let content: Vec<AssistantContent> = list
        .iter()
        .map(|(name, args, id)| {
            faux_tool_call(
                *name,
                args.as_object().expect("arguments are an object").clone(),
                FauxToolCallOptions {
                    id: Some((*id).to_owned()),
                },
            )
            .into()
        })
        .collect();
    faux_assistant_message(
        content,
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..Default::default()
        },
    )
}

fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}

fn results(entries: &[EntryRecord]) -> HashMap<String, ToolResultMessage> {
    entries
        .iter()
        .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
        .filter_map(|entry| match entry.model.as_ref()?.first()? {
            Message::ToolResult(result) => Some((result.tool_call_id.clone(), result.clone())),
            _ => None,
        })
        .collect()
}

fn text_items(content: &[TextOrImageContent]) -> String {
    content
        .iter()
        .map(|item| match item {
            TextOrImageContent::Text(text) => text.text.to_string(),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn text(message: Option<&ToolResultMessage>) -> String {
    message.map_or_else(String::new, |message| text_items(&message.content))
}

/// The diagnostic codes of a result as JSON, `null` for one without a code.
fn codes(result: &JsonValue) -> JsonValue {
    JsonValue::Array(
        result
            .get("diagnostics")
            .and_then(JsonValue::as_array)
            .map(|diagnostics| {
                diagnostics
                    .iter()
                    .map(|diagnostic| diagnostic.get("code").cloned().unwrap_or(JsonValue::Null))
                    .collect()
            })
            .unwrap_or_default(),
    )
}

fn codes_of<T: serde::Serialize>(result: &T) -> JsonValue {
    codes(&serde_json::to_value(result).unwrap())
}

fn diagnostics_of(entries: &[EntryRecord], call_id: &str) -> JsonValue {
    let entry = entries.iter().find(|each| {
        TOOL_RESULT_ENTRY.is(Some(each))
            && matches!(
                each.model.as_ref().and_then(|model| model.first()),
                Some(Message::ToolResult(result)) if result.tool_call_id == call_id
            )
    });
    codes(
        &entry
            .and_then(|entry| entry.data.clone())
            .unwrap_or_else(|| json!({})),
    )
}

/// What one `afterTool` call saw.
#[derive(Clone)]
struct Seen {
    call: ToolHookCall,
    result: ToolExecutionResult,
}

type SeenList = Arc<Mutex<Vec<Seen>>>;

async fn live(harness: &dyn Harness) -> Option<JsonValue> {
    harness
        .snapshot(
            &LIVE_DOC.erased(),
            DocArgs::owned(ROOT_CONVERSATION_ID),
            &context(),
        )
        .await
        .unwrap()
        .map(|value| value.to_value())
}

async fn tool_task_id(harness: &Arc<dyn Harness>, index: usize) -> TaskId {
    let id: Arc<Mutex<Option<TaskId>>> = Arc::default();
    {
        let id = id.clone();
        let harness = harness.clone();
        wait_for(
            move || {
                let id = id.clone();
                let harness = harness.clone();
                async move {
                    let found = live(harness.as_ref()).await.and_then(|live| {
                        serde_json::from_value::<TaskId>(live["tools"][index]["taskId"].clone())
                            .ok()
                    });
                    *id.lock() = found;
                    found.is_some()
                }
                .boxed()
            },
            None,
        )
        .await;
    }
    id.lock().expect("a tool task")
}

async fn status(harness: &dyn Harness, id: SubmissionId) -> JsonValue {
    let submission = harness
        .submission(id, &context())
        .await
        .unwrap()
        .expect("a submission");
    serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap()["status"].clone()
}

async fn submit_and_wait(root: &dyn Conversation, content: &str) -> JsonValue {
    let submission = root.submit(input(content), &context()).await.unwrap();
    serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap()
}

async fn task_json(harness: &dyn Harness, id: TaskId) -> JsonValue {
    serde_json::to_value(harness.get_task(id, &context()).await.unwrap()).unwrap()
}

fn text_output(text: &str) -> Option<Arc<Vec<TextOrImageContent>>> {
    Some(Arc::new(vec![TextOrImageContent::Text(TextContent::new(
        text.to_owned(),
    ))]))
}

fn tools(change: Option<ToolsChange>) -> AgentChange {
    AgentChange {
        tools: Some(change),
        ..AgentChange::default()
    }
}

fn setup() -> ChatSetup {
    chat_setup(RegisterFauxProviderOptions::default())
}

fn to_json<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::to_value(value).unwrap()
}

mod aftertool_on_results_the_call_phase_decides {
    use super::*;

    // #11043
    #[tokio::test]
    async fn sees_and_replaces_unavailable_invalid_and_blocked_results_with_the_raw_arguments() {
        let setup = setup();
        let ran = Arc::new(AtomicUsize::new(0));
        let echo = {
            let ran = ran.clone();
            tool(
                "echo",
                Arc::new(move |_, _, _| {
                    ran.fetch_add(1, Ordering::SeqCst);
                    async {
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: text_output("ran"),
                            ..Default::default()
                        }))
                    }
                    .boxed()
                }),
                no_extra,
            )
        };
        add_tool(&setup.registry, echo.clone(), None);
        add_tool(
            &setup.registry,
            tool("gone", returning(json!({ "output": [] })), no_extra),
            None,
        );
        let seen: SeenList = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(|call, _api, _context| {
                        let decision = match call.call.id.as_str() {
                            "block" => Some(BeforeToolDecision {
                                block: Some("not today".to_owned()),
                                ..Default::default()
                            }),
                            "rewrite" => Some(BeforeToolDecision {
                                arguments: Some(
                                    json!({ "text": { "not": "a string" } })
                                        .as_object()
                                        .unwrap()
                                        .clone(),
                                ),
                                ..Default::default()
                            }),
                            _ => None,
                        };
                        async move { Ok(decision) }.boxed()
                    })),
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        seen.lock().push(Seen {
                            call: call.clone(),
                            result: result.clone(),
                        });
                        let replaced = ToolExecutionResult {
                            output: text_output(&format!("hooked {}", call.call.id)),
                            details: Some(json!({ "by": "hook" })),
                            ..result
                        };
                        async move { Ok(Some(replaced)) }.boxed()
                    })),
                },
                None,
            );
        }
        let root_cell: Arc<OnceLock<Arc<dyn Conversation>>> = Arc::default();
        {
            let root_cell = root_cell.clone();
            let echo = echo.clone();
            setup.faux.set_responses(vec![
                FauxResponseStep::async_factory(move |_, _, _, _| {
                    let root = root_cell.get().expect("the root").clone();
                    let echo = echo.clone();
                    async move {
                        // The tool is offered but no longer resolves when its task runs.
                        root.configure(tools(Some(ToolsChange::Exactly(vec![echo]))), &context())
                            .await
                            .unwrap();
                        Ok(calls_message(&[
                            ("gone", json!({}), "unavailable"),
                            ("echo", json!({ "text": { "not": "a string" } }), "invalid"),
                            ("echo", json!({ "text": "x" }), "rewrite"),
                            ("echo", json!({}), "block"),
                        ]))
                    }
                }),
                done(),
            ]);
        }
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.clone();
        let _ = root_cell.set(root.clone());
        let settled = submit_and_wait(root.as_ref(), "go").await;
        assert_eq!(settled["status"], "done");
        assert_eq!(ran.load(Ordering::SeqCst), 0);
        let seen = seen.lock().clone();
        let by_id: HashMap<String, Seen> = seen
            .iter()
            .map(|each| (each.call.call.id.clone(), each.clone()))
            .collect();
        let mut keys: Vec<&String> = by_id.keys().collect();
        keys.sort();
        assert_eq!(keys, ["block", "invalid", "rewrite", "unavailable"]);
        assert_eq!(
            codes_of(&by_id["unavailable"].result),
            json!(["tool_unavailable"])
        );
        assert_eq!(
            codes_of(&by_id["invalid"].result),
            json!(["invalid_arguments"])
        );
        assert_eq!(
            codes_of(&by_id["rewrite"].result),
            json!(["invalid_arguments"])
        );
        assert_eq!(codes_of(&by_id["block"].result), json!(["blocked"]));
        // Hooks see the call as the model made it, also when it is invalid or `beforeTool` rewrote it.
        assert_eq!(
            by_id["invalid"].call.call.arguments.to_value(),
            json!({ "text": { "not": "a string" } })
        );
        assert_eq!(
            by_id["rewrite"].call.call.arguments.to_value(),
            json!({ "text": "x" })
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let messages = results(&entries);
        for id in ["unavailable", "invalid", "rewrite", "block"] {
            let message = &messages[id];
            assert_match_object(
                &to_json(message),
                &json!({ "isError": true, "details": { "by": "hook" } }),
            );
            assert!(
                text(Some(message)).starts_with(&format!("hooked {id}|<harness>")),
                "{}",
                text(Some(message))
            );
        }
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn bounds_a_replacement_output_with_the_tool_s_limits_or_the_defaults_for_an_unresolved_tool()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "small",
                returning(json!({ "output": [] })),
                |registration| {
                    registration.output_limits =
                        Some(serde_json::from_value(json!({ "maxBytes": 10 })).unwrap());
                },
            ),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|_call, _api, _context| {
                    async {
                        Ok(Some(BeforeToolDecision {
                            block: Some("no".to_owned()),
                            ..Default::default()
                        }))
                    }
                    .boxed()
                })),
                after_tool: Some(Arc::new(|call, result, _api, _context| {
                    let output = if call.call.id == "c2" {
                        "x".repeat(100)
                    } else {
                        "y".repeat(60 * 1024)
                    };
                    let replaced = ToolExecutionResult {
                        output: text_output(&output),
                        ..result
                    };
                    async move { Ok(Some(replaced)) }.boxed()
                })),
            },
            None,
        );
        let root_cell: Arc<OnceLock<Arc<dyn Conversation>>> = Arc::default();
        {
            let root_cell = root_cell.clone();
            setup.faux.set_responses(vec![
                FauxResponseStep::async_factory(move |_, _, _, _| {
                    let root = root_cell.get().expect("the root").clone();
                    async move {
                        root.configure(tools(Some(ToolsChange::Exactly(Vec::new()))), &context())
                            .await
                            .unwrap();
                        Ok(calls_message(&[("small", json!({}), "c1")]))
                    }
                }),
                done(),
            ]);
        }
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.clone();
        let _ = root_cell.set(root.clone());
        submit_and_wait(root.as_ref(), "go").await;
        root.configure(tools(None), &context()).await.unwrap();
        setup
            .faux
            .set_responses(vec![calls(&[("small", json!({}), "c2")]), done()]);
        submit_and_wait(root.as_ref(), "again").await;
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        let messages = results(&entries);
        // Unresolved: the default 50 KB.
        let unresolved = &messages["c1"].content[0];
        assert!(
            matches!(unresolved, TextOrImageContent::Text(text) if text.text.len() == 50 * 1024)
        );
        assert_eq!(
            diagnostics_of(&entries, "c1"),
            json!(["tool_unavailable", "truncated"])
        );
        let bounded = &messages["c2"].content[0];
        assert!(matches!(bounded, TextOrImageContent::Text(text) if *text.text == *"x".repeat(10)));
        assert_eq!(
            diagnostics_of(&entries, "c2"),
            json!(["blocked", "truncated"])
        );
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn lets_a_hook_s_terminate_on_a_blocked_call_count_toward_the_round() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool(
                "echo",
                returning(json!({ "output": [], "control": { "terminate": true } })),
                no_extra,
            ),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|call, _api, _context| {
                    let decision = (call.call.id == "c2").then(|| BeforeToolDecision {
                        block: Some("no".to_owned()),
                        ..Default::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                after_tool: Some(Arc::new(|_call, result, _api, _context| {
                    let replaced = ToolExecutionResult {
                        control: Some(ToolControl {
                            terminate: Some(true),
                            ..Default::default()
                        }),
                        ..result
                    };
                    async move { Ok(Some(replaced)) }.boxed()
                })),
            },
            None,
        );
        setup.faux.set_responses(vec![
            calls(&[("echo", json!({}), "c1"), ("echo", json!({}), "c2")]),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let settled = submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(settled["status"], "done");
        // The round terminated: no second request.
        assert_eq!(setup.faux.state.lock().call_count, 1);
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn runs_on_nested_invalid_and_blocked_calls_the_caller_gets_diagnostics_and_details_not_output()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool("echo", returning(json!({ "output": [] })), no_extra),
            None,
        );
        let nested: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    Arc::new(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            for (name, args) in [
                                ("echo", json!({ "text": { "not": "a string" } })),
                                ("echo", json!({ "text": "secret" })),
                                ("missing", json!({})),
                            ] {
                                let result =
                                    api.execute_tool(name, args, &call_context, None).await?;
                                nested.lock().push(result);
                            }
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                        .boxed()
                    }),
                    no_extra,
                ),
                None,
            );
        }
        let seen: Arc<Mutex<Vec<ToolHookCall>>> = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: Some(Arc::new(|call, _api, _context| {
                        let decision =
                            (call.call.arguments.to_value()["text"] == "secret").then(|| {
                                BeforeToolDecision {
                                    block: Some("no secrets".to_owned()),
                                    ..Default::default()
                                }
                            });
                        async move { Ok(decision) }.boxed()
                    })),
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        if call.parent.is_none() {
                            return async { Ok(None) }.boxed();
                        }
                        seen.lock().push(call.clone());
                        let mut diagnostics = result.diagnostics.clone().unwrap_or_default();
                        diagnostics.push(
                            serde_json::from_value(
                                json!({ "severity": "info", "code": "hooked", "message": "seen" }),
                            )
                            .unwrap(),
                        );
                        let replaced = ToolExecutionResult {
                            output: text_output("dropped"),
                            structured_output: Some(json!({ "dropped": true })),
                            details: Some(json!({ "hooked": call.call.id })),
                            diagnostics: Some(diagnostics),
                            ..result
                        };
                        async move { Ok(Some(replaced)) }.boxed()
                    })),
                },
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("batch", json!({}), "c1")]), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        let seen = seen.lock().clone();
        assert_eq!(
            seen.iter()
                .map(|call| call.call.id.as_str())
                .collect::<Vec<_>>(),
            ["c1/1", "c1/2", "c1/3"]
        );
        assert!(seen.iter().all(|call| {
            call.parent
                .as_ref()
                .is_some_and(|parent| parent.call_id == "c1")
        }));
        let nested = nested.lock().clone();
        assert_eq!(
            JsonValue::Array(
                nested
                    .iter()
                    .map(|result| json!([result.is_error, codes_of(result)]))
                    .collect()
            ),
            json!([
                [true, ["invalid_arguments", "hooked"]],
                [true, ["blocked", "hooked"]],
                [true, ["tool_unavailable", "hooked"]],
            ])
        );
        assert_eq!(
            nested
                .iter()
                .map(|result| result.details.clone())
                .collect::<Vec<_>>(),
            [
                Some(json!({ "hooked": "c1/1" })),
                Some(json!({ "hooked": "c1/2" })),
                Some(json!({ "hooked": "c1/3" })),
            ]
        );
        // A Harness error result has no structured output, even when a hook supplies one.
        assert_eq!(nested[1].structured_output, None);
        assert_eq!(nested[2].structured_output, None);
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn gives_a_nested_call_a_hook_turns_into_a_success_its_output_as_value_unless_the_tool_has_a_schema()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool("plain", returning(json!({ "output": [] })), no_extra),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "typed",
                returning(json!({ "output": [], "structuredOutput": { "ok": true } })),
                |registration| {
                    registration.structured_output_schema =
                        Some(obj([("ok", bool().into())]).into_value());
                },
            ),
            None,
        );
        let nested: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        {
            let nested = nested.clone();
            add_tool(
                &setup.registry,
                tool(
                    "batch",
                    Arc::new(move |_args, api, call_context| {
                        let nested = nested.clone();
                        async move {
                            for name in ["plain", "typed"] {
                                let result = api
                                    .execute_tool(name, json!({}), &call_context, None)
                                    .await?;
                                nested.lock().push(result);
                            }
                            Ok(ToolReturn::Result(ToolExecutionResult::default()))
                        }
                        .boxed()
                    }),
                    no_extra,
                ),
                None,
            );
        }
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(|call, _api, _context| {
                    let decision = call.parent.is_some().then(|| BeforeToolDecision {
                        block: Some("no".to_owned()),
                        ..Default::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                after_tool: Some(Arc::new(|call, _result, _api, _context| {
                    let replaced = call.parent.is_some().then(|| ToolExecutionResult {
                        output: text_output(&format!("fine {}", call.call.name)),
                        structured_output: Some(json!({ "ok": false })),
                        ..Default::default()
                    });
                    async move { Ok(replaced) }.boxed()
                })),
            },
            None,
        );
        setup
            .faux
            .set_responses(vec![calls(&[("batch", json!({}), "c1")]), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        let nested = nested.lock().clone();
        assert_eq!(
            nested
                .iter()
                .map(|result| (result.is_error, result.structured_output.clone()))
                .collect::<Vec<_>>(),
            [(false, Some(json!("fine plain"))), (false, None)]
        );
        opened.harness.close(&context()).await.unwrap();
    }
}

mod aftertool_on_results_rebuilt_from_the_slot {
    use super::*;

    /// A tool that writes output, then blocks until its invocation is cancelled.
    struct Blocking {
        registration: ToolRegistration,
        started: Deferred<()>,
        runs: Arc<AtomicUsize>,
    }

    fn blocking(name: &str, extra: impl FnOnce(&mut ToolRegistration)) -> Blocking {
        let started = deferred::<()>();
        let runs = Arc::new(AtomicUsize::new(0));
        let registration = {
            let started = started.clone();
            let runs = runs.clone();
            let name = name.to_owned();
            tool(
                &name.clone(),
                Arc::new(move |_args, api, call_context| {
                    let started = started.clone();
                    let runs = runs.clone();
                    let name = name.clone();
                    async move {
                        let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                        api.output(
                            pi_durable::harness::types::OutputChunk::Text(&format!(
                                "{name} {}\n",
                                "o".repeat(40)
                            )),
                            None,
                        )?;
                        api.details(json!({ "run": run }), &call_context).await?;
                        started.resolve(());
                        aborted::<ToolReturn>(call_context.abort_signal().unwrap().clone()).await
                    }
                    .boxed()
                }),
                extra,
            )
        };
        Blocking {
            registration,
            started,
            runs,
        }
    }

    fn tail_limits(registration: &mut ToolRegistration) {
        registration.output_limits =
            Some(serde_json::from_value(json!({ "maxBytes": 10, "retain": "tail" })).unwrap());
    }

    fn progress(persist_within_ms: f64) -> pi_durable::harness::types::PartialProgressPolicy {
        pi_durable::harness::types::PartialProgressPolicy {
            partial_interval_ms: None,
            output_interval_ms: Some(0.0),
            persist_within_ms: Some(persist_within_ms),
        }
    }

    /// An `afterTool` that records what it saw, then never returns: the host dies inside the hook.
    fn hanging_hook(seen: SeenList, hanging: Deferred<()>) -> ToolHooks {
        ToolHooks {
            before_tool: None,
            after_tool: Some(Arc::new(move |call, result, _api, _context| {
                seen.lock().push(Seen { call, result });
                hanging.resolve(());
                // Never returns: the host dies inside the hook.
                futures::future::pending().boxed()
            })),
        }
    }

    fn seen_codes(seen: &SeenList) -> Vec<JsonValue> {
        seen.lock()
            .iter()
            .map(|each| codes_of(&each.result))
            .collect()
    }

    // #11043
    #[tokio::test]
    async fn runs_on_an_interrupted_call_a_replaced_output_loses_the_slot_s_truncation_diagnostic()
    {
        let sqlite = sqlite_path();
        let setup = setup();
        setup.settings.lock().progress = Some(progress(0.0));
        let work = blocking("work", tail_limits);
        let keep = blocking("keep", tail_limits);
        add_tool(&setup.registry, work.registration.clone(), None);
        add_tool(&setup.registry, keep.registration.clone(), None);
        let seen: SeenList = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: None,
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        seen.lock().push(Seen {
                            call: call.clone(),
                            result: result.clone(),
                        });
                        let replaced = (call.call.name == "work").then(|| ToolExecutionResult {
                            output: text_output("redacted"),
                            ..result
                        });
                        async move { Ok(replaced) }.boxed()
                    })),
                },
                None,
            );
        }
        setup.faux.set_responses(vec![
            calls(&[("work", json!({}), "c1"), ("keep", json!({}), "c2")]),
            done(),
        ]);
        let opened = open(&sqlite, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        work.started.promise.clone().await.unwrap();
        keep.started.promise.clone().await.unwrap();
        stored().await;
        opened.kill();

        let opened = open(&sqlite, &setup).await;
        assert_eq!(status(opened.harness.as_ref(), id).await, "done");
        let mut pairs: Vec<JsonValue> = seen
            .lock()
            .iter()
            .map(|each| json!([each.call.call.id, codes_of(&each.result)]))
            .collect();
        pairs.sort_by_key(|pair| pair.to_string());
        assert_eq!(
            pairs,
            [
                json!(["c1", ["interrupted"]]),
                json!(["c2", ["interrupted"]])
            ]
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let messages = results(&entries);
        assert!(text(messages.get("c1")).starts_with("redacted|"));
        assert_match_object(
            &to_json(&messages.get("c1")),
            &json!({ "isError": true, "details": { "run": 1 } }),
        );
        assert_eq!(diagnostics_of(&entries, "c1"), json!(["interrupted"]));
        // The kept output keeps its truncation diagnostic, after the hooks' result.
        assert_eq!(
            diagnostics_of(&entries, "c2"),
            json!(["interrupted", "truncated"])
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    /// Rust-only: upstream keeps the slot's truncation diagnostic only while `afterTool` returns the same output array
    /// (`final.output === result.output`). A hook that builds an equal array drops it; one that spreads the result
    /// keeps it. The expected entries are what upstream stores at the pin, read with a vitest script run against it.
    #[tokio::test]
    async fn an_interrupted_call_keeps_the_slot_s_truncation_diagnostic_only_for_the_same_output_array()
     {
        let sqlite = sqlite_path();
        let setup = setup();
        setup.settings.lock().progress = Some(progress(0.0));
        let equal = blocking("equal", tail_limits);
        let spread = blocking("spread", tail_limits);
        add_tool(&setup.registry, equal.registration.clone(), None);
        add_tool(&setup.registry, spread.registration.clone(), None);
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(move |call, result, _api, _context| {
                    let replaced = if call.call.name == "equal" {
                        // `{ ...result, output: result.output.map((item) => ({ ...item })) }`
                        let output = result.output.as_deref().cloned().map(Arc::new);
                        ToolExecutionResult { output, ..result }
                    } else {
                        // `{ ...result }`
                        ToolExecutionResult { ..result }
                    };
                    async move { Ok(Some(replaced)) }.boxed()
                })),
            },
            None,
        );
        setup.faux.set_responses(vec![
            calls(&[("equal", json!({}), "c1"), ("spread", json!({}), "c2")]),
            done(),
        ]);
        let opened = open(&sqlite, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        equal.started.promise.clone().await.unwrap();
        spread.started.promise.clone().await.unwrap();
        stored().await;
        opened.kill();

        let opened = open(&sqlite, &setup).await;
        assert_eq!(status(opened.harness.as_ref(), id).await, "done");
        let entries: Vec<JsonValue> = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .map(|entry| {
                let mut entry = to_json(entry);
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
            .collect();
        let interrupted = |name: &str| {
            json!({
                "severity": "error",
                "code": "interrupted",
                "message": format!("Tool {name} was interrupted and may have partially run"),
            })
        };
        let truncated = json!({
            "severity": "warn",
            "code": "truncated",
            "message": "Output truncated: 0 lines, 38 bytes dropped",
        });
        assert_eq!(
            entries,
            [
                json!({
                    "model": [{
                        "role": "toolResult",
                        "toolCallId": "c1",
                        "toolName": "equal",
                        "content": [
                            { "type": "text", "text": "ooooooooo\n" },
                            {
                                "type": "text",
                                "text": "<harness>\n[error] Tool equal was interrupted and may have partially run\n</harness>",
                            },
                        ],
                        "details": { "run": 1 },
                        "isError": true,
                    }],
                    "data": { "diagnostics": [interrupted("equal")] },
                    "kind": "pi.tool-result",
                }),
                json!({
                    "model": [{
                        "role": "toolResult",
                        "toolCallId": "c2",
                        "toolName": "spread",
                        "content": [
                            { "type": "text", "text": "ooooooooo\n" },
                            {
                                "type": "text",
                                "text": "<harness>\n[error] Tool spread was interrupted and may have partially run\n[warn] Output truncated: 0 lines, 38 bytes dropped\n</harness>",
                            },
                        ],
                        "details": { "run": 1 },
                        "isError": true,
                    }],
                    "data": { "diagnostics": [interrupted("spread"), truncated] },
                    "kind": "pi.tool-result",
                }),
            ]
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    // #11043
    #[tokio::test]
    async fn runs_on_an_abort_result_but_not_on_the_aborted_results_of_calls_that_never_started() {
        let setup = setup();
        setup.settings.lock().tool_execution =
            Some(pi_durable::harness::types::ToolExecutionMode::Sequential);
        let first = blocking("first", no_extra);
        add_tool(&setup.registry, first.registration.clone(), None);
        add_tool(
            &setup.registry,
            tool("second", returning(json!({ "output": [] })), no_extra),
            None,
        );
        let seen: SeenList = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: None,
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        seen.lock().push(Seen {
                            call,
                            result: result.clone(),
                        });
                        let replaced = ToolExecutionResult {
                            details: Some(json!({ "hooked": true })),
                            ..result
                        };
                        async move { Ok(Some(replaced)) }.boxed()
                    })),
                },
                None,
            );
        }
        setup.faux.set_responses(vec![
            calls(&[("first", json!({}), "c1"), ("second", json!({}), "c2")]),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.clone();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        first.started.promise.clone().await.unwrap();
        root.abort(&context(), None).await.unwrap();
        assert_eq!(
            to_json(&submission.wait(&context()).await.unwrap())["status"],
            "unanswered"
        );
        assert_eq!(
            seen.lock()
                .iter()
                .map(|each| json!([each.call.call.id, codes_of(&each.result)]))
                .collect::<Vec<_>>(),
            [json!(["c1", ["aborted"]])]
        );
        let messages = results(&all_entries(root.as_ref(), None).await.unwrap());
        assert_match_object(
            &to_json(&messages.get("c1")),
            &json!({ "isError": true, "details": { "hooked": true } }),
        );
        assert_eq!(
            messages
                .get("c2")
                .and_then(|message| message.details.clone()),
            None
        );
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn reports_a_throwing_hook_on_an_abort_result_and_settles_the_result_as_built() {
        let setup = setup();
        let work = blocking("work", no_extra);
        add_tool(&setup.registry, work.registration.clone(), None);
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(|_call, _result, _api, _context| {
                    async { Err(plain_error("hook failed")) }.boxed()
                })),
            },
            None,
        );
        setup
            .faux
            .set_responses(vec![calls(&[("work", json!({}), "c1")]), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.clone();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        work.started.promise.clone().await.unwrap();
        root.abort(&context(), None).await.unwrap();
        assert_eq!(
            to_json(&submission.wait(&context()).await.unwrap())["status"],
            "unanswered"
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert!(text(results(&entries).get("c1")).starts_with(&format!("work {}", "o".repeat(40))));
        assert_eq!(diagnostics_of(&entries, "c1"), json!(["aborted"]));
        assert!(
            setup
                .reports
                .lock()
                .iter()
                .any(|error| message(error) == "hook failed")
        );
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn settles_an_abort_without_the_hooks_in_the_abort_handler_s_last_attempt() {
        let sqlite = sqlite_path();
        let setup = setup();
        setup.settings.lock().restart_limit = Some(2.0);
        setup.settings.lock().progress = Some(progress(0.0));
        let work = blocking("work", no_extra);
        add_tool(&setup.registry, work.registration.clone(), None);
        let seen: SeenList = Arc::default();
        let hanging = deferred::<()>();
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            hanging_hook(seen.clone(), hanging.clone()),
            None,
        );
        setup
            .faux
            .set_responses(vec![calls(&[("work", json!({}), "c1")]), done()]);
        let opened = open(&sqlite, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        work.started.promise.clone().await.unwrap();
        let task_id = tool_task_id(&opened.harness, 0).await;
        stored().await;
        tokio::spawn(opened.root.abort(&context(), None));
        hanging.promise.clone().await.unwrap();
        opened.kill();

        // One restart, at the limit minus one: the attempt the scheduler would fault when cut off runs no hooks.
        let opened = open(&sqlite, &setup).await;
        assert_eq!(status(opened.harness.as_ref(), id).await, "unanswered");
        assert_eq!(seen_codes(&seen), [json!(["aborted"])]);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert!(text(results(&entries).get("c1")).starts_with(&format!("work {}", "o".repeat(40))));
        assert_eq!(diagnostics_of(&entries, "c1"), json!(["aborted"]));
        assert_match_object(
            &task_json(opened.harness.as_ref(), task_id).await["state"],
            &json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    // #11043
    #[tokio::test]
    async fn sees_the_held_progress_of_an_aborted_call_and_the_result_stores_it() {
        let sqlite = sqlite_path();
        let setup = setup();
        // Progress commits are held in memory until the result commit stores them.
        setup.settings.lock().progress = Some(progress(60_000.0));
        let work = blocking("work", no_extra);
        add_tool(&setup.registry, work.registration.clone(), None);
        let seen: SeenList = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: None,
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        seen.lock().push(Seen { call, result });
                        async { Ok(None) }.boxed()
                    })),
                },
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("work", json!({}), "c1")]), done()]);
        let opened = open(&sqlite, &setup).await;
        let submission = opened.root.submit(input("go"), &context()).await.unwrap();
        work.started.promise.clone().await.unwrap();
        opened.root.abort(&context(), None).await.unwrap();
        assert_eq!(
            to_json(&submission.wait(&context()).await.unwrap())["status"],
            "unanswered"
        );
        let seen = seen.lock().clone();
        assert_eq!(seen.len(), 1);
        assert_match_object(
            &to_json(&seen[0].result),
            &json!({ "details": { "run": 1 } }),
        );
        assert_eq!(
            text_items(
                seen[0]
                    .result
                    .output
                    .as_deref()
                    .map_or(&[][..], Vec::as_slice)
            ),
            format!("work {}\n", "o".repeat(40))
        );
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&sqlite, &setup).await;
        let messages = results(&all_entries(opened.root.as_ref(), None).await.unwrap());
        let message = messages.get("c1");
        assert_match_object(
            &to_json(&message),
            &json!({ "isError": true, "details": { "run": 1 } }),
        );
        assert!(text(message).starts_with(&format!("work {}", "o".repeat(40))));
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    // #11043
    #[tokio::test]
    async fn runs_on_an_abandoned_nested_call_s_result() {
        let sqlite = sqlite_path();
        let setup = setup();
        let gated = deferred::<()>();
        let gate = Arc::new(AtomicBool::new(true));
        add_tool(
            &setup.registry,
            tool("gated", returning(json!({ "output": [] })), no_extra),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "batch",
                Arc::new(|_args, api, call_context| {
                    async move {
                        api.execute_tool("gated", json!({}), &call_context, None)
                            .await?;
                        Ok(ToolReturn::Result(ToolExecutionResult::default()))
                    }
                    .boxed()
                }),
                no_extra,
            ),
            None,
        );
        let seen: SeenList = Arc::default();
        {
            let seen = seen.clone();
            let gated = gated.clone();
            let gate = gate.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    // Holds the nested call in its `call` phase, before intent, until the Harness closes.
                    before_tool: Some(Arc::new(move |call, _api, hook_context| {
                        if call.call.name != "gated" || !gate.load(Ordering::SeqCst) {
                            return async { Ok(None) }.boxed();
                        }
                        gated.resolve(());
                        let signal = hook_context.abort_signal().unwrap().clone();
                        async move { aborted::<Option<BeforeToolDecision>>(signal).await }.boxed()
                    })),
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        if call.parent.is_none() {
                            return async { Ok(None) }.boxed();
                        }
                        seen.lock().push(Seen {
                            call,
                            result: result.clone(),
                        });
                        let replaced = ToolExecutionResult {
                            details: Some(json!({ "hooked": true })),
                            ..result
                        };
                        async move { Ok(Some(replaced)) }.boxed()
                    })),
                },
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("batch", json!({}), "c1")]), done()]);
        let opened = open(&sqlite, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        gated.promise.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        gate.store(false, Ordering::SeqCst);

        let opened = open(&sqlite, &setup).await;
        assert_eq!(status(opened.harness.as_ref(), id).await, "done");
        assert_eq!(
            seen.lock()
                .iter()
                .map(|each| json!([each.call.call.id, codes_of(&each.result)]))
                .collect::<Vec<_>>(),
            [json!(["c1/1", ["abandoned"]])]
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }

    // #11043
    #[tokio::test]
    async fn runs_on_a_restart_limit_result_at_the_limit_and_not_once_the_hooks_themselves_were_cut_off()
     {
        let sqlite = sqlite_path();
        let setup = setup();
        setup.settings.lock().restart_limit = Some(1.0);
        setup.settings.lock().progress = Some(progress(0.0));
        let work = blocking("work", no_extra);
        add_tool(&setup.registry, work.registration.clone(), None);
        let seen: SeenList = Arc::default();
        let hanging = deferred::<()>();
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            hanging_hook(seen.clone(), hanging.clone()),
            None,
        );
        setup
            .faux
            .set_responses(vec![calls(&[("work", json!({}), "c1")]), done()]);
        let opened = open(&sqlite, &setup).await;
        let id = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        work.started.promise.clone().await.unwrap();
        let task_id = tool_task_id(&opened.harness, 0).await;
        stored().await;
        opened.kill();

        // Cut off once, at the limit: the task ends itself, and the hooks run on its result.
        let opened = open(&sqlite, &setup).await;
        hanging.promise.clone().await.unwrap();
        assert_eq!(seen_codes(&seen), [json!(["restart_limit"])]);
        opened.kill();

        // Past the limit: ends without the hooks.
        let opened = open(&sqlite, &setup).await;
        assert_eq!(status(opened.harness.as_ref(), id).await, "done");
        assert_eq!(seen.lock().len(), 1);
        assert_eq!(work.runs.load(Ordering::SeqCst), 1);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(diagnostics_of(&entries, "c1"), json!(["restart_limit"]));
        assert_match_object(
            &task_json(opened.harness.as_ref(), task_id).await["state"],
            &json!({
                "status": "terminal",
                "outcome": { "status": "failed", "error": { "detail": { "reason": "restart_limit" } } },
            }),
        );
        opened.harness.close(&context()).await.unwrap();
        sqlite.cleanup().await;
    }
}

mod calls_to_tools_the_request_did_not_offer {
    use super::*;

    fn sequential(setup: &ChatSetup) {
        setup.settings.lock().tool_execution =
            Some(pi_durable::harness::types::ToolExecutionMode::Sequential);
    }

    // #11043
    #[tokio::test]
    async fn run_aftertool_inside_their_own_tool_task() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<(String, TaskId)>>> = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: None,
                    after_tool: Some(Arc::new(move |call, result, api, _context| {
                        seen.lock().push((call.call.id.clone(), api.task_id()));
                        let replaced = ToolExecutionResult {
                            output: text_output("try another tool"),
                            ..result
                        };
                        async move { Ok(Some(replaced)) }.boxed()
                    })),
                },
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![calls(&[("ghost", json!({}), "c1")]), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        let seen = seen.lock().clone();
        assert_eq!(
            seen.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
            ["c1"]
        );
        assert_match_object(
            &task_json(opened.harness.as_ref(), seen[0].1).await,
            &json!({
                "kind": "pi.tool",
                "input": { "kind": "model", "callId": "c1", "unoffered": true },
            }),
        );
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert!(text(results(&entries).get("c1")).starts_with("try another tool|"));
        assert_eq!(diagnostics_of(&entries, "c1"), json!(["tool_unavailable"]));
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn count_toward_a_round_s_terminate() {
        let setup = setup();
        add_tool(
            &setup.registry,
            tool("echo", returning(json!({ "output": [] })), no_extra),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(|_call, result, _api, _context| {
                    let replaced = ToolExecutionResult {
                        control: Some(ToolControl {
                            terminate: Some(true),
                            ..Default::default()
                        }),
                        ..result
                    };
                    async move { Ok(Some(replaced)) }.boxed()
                })),
            },
            None,
        );
        setup.faux.set_responses(vec![
            calls(&[("echo", json!({}), "c1"), ("ghost", json!({}), "c2")]),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let settled = submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(settled["status"], "done");
        assert_eq!(setup.faux.state.lock().call_count, 1);
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn take_their_turn_in_a_sequential_round_and_the_last_handoff_in_call_order_wins() {
        let setup = setup();
        sequential(&setup);
        let order: Arc<Mutex<Vec<String>>> = Arc::default();
        for name in ["a", "b"] {
            let order = order.clone();
            add_tool(
                &setup.registry,
                tool(
                    name,
                    Arc::new(move |_, _, _| {
                        order.lock().push(name.to_owned());
                        async {
                            Ok(ToolReturn::Result(ToolExecutionResult {
                                output: Some(Vec::new().into()),
                                ..Default::default()
                            }))
                        }
                        .boxed()
                    }),
                    no_extra,
                ),
                None,
            );
        }
        {
            let order = order.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: None,
                    after_tool: Some(Arc::new(move |call, result, _api, _context| {
                        order.lock().push(format!("hook {}", call.call.id));
                        let replaced = (call.call.id != "c1").then(|| ToolExecutionResult {
                            control: Some(ToolControl {
                                handoff: Some(format!("from {}", call.call.id)),
                                ..Default::default()
                            }),
                            ..result
                        });
                        async move { Ok(replaced) }.boxed()
                    })),
                },
                None,
            );
        }
        setup.faux.set_responses(vec![
            calls(&[
                ("a", json!({}), "c1"),
                ("ghost", json!({}), "c2"),
                ("b", json!({}), "c3"),
            ]),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(*order.lock(), ["a", "hook c1", "hook c2", "b", "hook c3"]);
        let resets: Vec<JsonValue> = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| RESET_ENTRY.is(Some(entry)))
            .map(|entry| {
                to_json(&entry.model.as_ref().and_then(|model| model.first()))["content"].clone()
            })
            .collect();
        assert_eq!(resets, [json!("from c3")]);
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn each_get_a_tool_task_in_a_parallel_round_of_only_such_calls() {
        let setup = setup();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let seen = seen.clone();
            add_hooks(
                &setup.registry,
                &TOOL_TASK,
                ToolHooks {
                    before_tool: None,
                    after_tool: Some(Arc::new(move |call, _result, _api, _context| {
                        seen.lock().push(call.call.id.clone());
                        async { Ok(None) }.boxed()
                    })),
                },
                None,
            );
        }
        setup.faux.set_responses(vec![
            calls(&[
                ("ghost", json!({}), "c1"),
                ("spirit", json!({}), "c2"),
                ("ghost", json!({}), "c3"),
            ]),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let settled = submit_and_wait(opened.root.as_ref(), "go").await;
        assert_eq!(settled["status"], "done");
        let mut seen = seen.lock().clone();
        seen.sort();
        assert_eq!(seen, ["c1", "c2", "c3"]);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        for id in ["c1", "c2", "c3"] {
            assert_eq!(diagnostics_of(&entries, id), json!(["tool_unavailable"]));
        }
        // The round's results go to the next request.
        assert_eq!(setup.faux.state.lock().call_count, 2);
        opened.harness.close(&context()).await.unwrap();
    }

    // #11043
    #[tokio::test]
    async fn keep_their_flag_in_a_version_2_generation_s_sequential_round_also_one_migrated_from_version_1()
     {
        for version in [2, 1] {
            let sqlite = sqlite_path();
            let setup = setup();
            sequential(&setup);
            let started = deferred::<()>();
            let runs = Arc::new(AtomicUsize::new(0));
            let a = {
                let started = started.clone();
                tool(
                    "a",
                    Arc::new(move |_args, _api, call_context| {
                        let started = started.clone();
                        let runs = runs.fetch_add(1, Ordering::SeqCst) + 1;
                        async move {
                            if runs > 1 {
                                return Ok(ToolReturn::Result(ToolExecutionResult {
                                    output: Some(Vec::new().into()),
                                    ..Default::default()
                                }));
                            }
                            started.resolve(());
                            aborted::<ToolReturn>(call_context.abort_signal().unwrap().clone())
                                .await
                        }
                        .boxed()
                    }),
                    |registration| {
                        registration.replay = Some(pi_durable::harness::types::ToolReplay::Safe);
                    },
                )
            };
            add_tool(&setup.registry, a.clone(), None);
            add_tool(
                &setup.registry,
                tool(
                    "ghost",
                    returning(json!({ "output": [{ "type": "text", "text": "ran" }] })),
                    no_extra,
                ),
                None,
            );
            setup.faux.set_responses(vec![
                calls(&[("a", json!({}), "c1"), ("ghost", json!({}), "c2")]),
                done(),
            ]);
            let opened = open(&sqlite, &setup).await;
            let root = opened.root.clone();
            // `ghost` is registered, but not offered to this request.
            root.configure(
                tools(Some(ToolsChange::Exactly(vec![a.clone()]))),
                &context(),
            )
            .await
            .unwrap();
            let id = root.submit(input("go"), &context()).await.unwrap().id();
            started.promise.clone().await.unwrap();
            let live = live(opened.harness.as_ref())
                .await
                .expect("a live document");
            let generation: TaskId = serde_json::from_value(live["run"]["taskId"].clone()).unwrap();
            assert_eq!(
                live["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|slot| json!([slot["callId"], slot.get("unoffered")]))
                    .collect::<Vec<_>>(),
                [json!(["c1", null]), json!(["c2", true])]
            );
            assert_eq!(
                task_json(opened.harness.as_ref(), generation).await["version"],
                3
            );
            // The tools are offered when the round goes on: only the flag keeps `ghost` from running.
            root.configure(tools(None), &context()).await.unwrap();
            opened.harness.close(&context()).await.unwrap();
            if version == 1 {
                let storage = open_node_sqlite_storage(&sqlite.path, Default::default())
                    .await
                    .unwrap();
                let record = storage.task(generation, &context()).await.unwrap().unwrap();
                commit_writes(
                    &storage,
                    vec![StorageWrite::Task {
                        value: Box::new(TaskRecord {
                            version: 1,
                            ..record
                        }),
                    }],
                    &context(),
                )
                .await
                .unwrap();
                storage.close(&context()).await.unwrap();
            }

            let opened = open(&sqlite, &setup).await;
            let root = opened.root.clone();
            assert_eq!(status(opened.harness.as_ref(), id).await, "done");
            assert_eq!(
                task_json(opened.harness.as_ref(), generation).await["version"],
                3
            );
            let entries = all_entries(root.as_ref(), None).await.unwrap();
            assert_eq!(diagnostics_of(&entries, "c2"), json!(["tool_unavailable"]));
            assert!(!text(results(&entries).get("c2")).contains("ran"));
            opened.harness.close(&context()).await.unwrap();
            sqlite.cleanup().await;
        }
    }

    // #11043
    #[tokio::test]
    async fn settle_unavailable_not_aborted_when_their_sequential_round_is_aborted_before_they_start()
     {
        let setup = setup();
        sequential(&setup);
        let started = deferred::<()>();
        {
            let started = started.clone();
            add_tool(
                &setup.registry,
                tool(
                    "wait",
                    Arc::new(move |_args, _api, call_context| {
                        let started = started.clone();
                        async move {
                            started.resolve(());
                            aborted::<ToolReturn>(call_context.abort_signal().unwrap().clone())
                                .await
                        }
                        .boxed()
                    }),
                    no_extra,
                ),
                None,
            );
        }
        setup.faux.set_responses(vec![
            calls(&[("wait", json!({}), "c1"), ("ghost", json!({}), "c2")]),
            done(),
        ]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.clone();
        let submission = root.submit(input("go"), &context()).await.unwrap();
        started.promise.clone().await.unwrap();
        root.abort(&context(), None).await.unwrap();
        assert_eq!(
            to_json(&submission.wait(&context()).await.unwrap())["status"],
            "unanswered"
        );
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(diagnostics_of(&entries, "c1"), json!(["aborted"]));
        assert_eq!(diagnostics_of(&entries, "c2"), json!(["tool_unavailable"]));
        opened.harness.close(&context()).await.unwrap();
    }
}

/// Rust-only: `afterTool` hooks that return details or structured output nested 100,000 levels deep, which upstream's
/// copies cannot walk (`copyJson` throws a RangeError). The expected values are what upstream stores and reports at
/// the pin, read with a vitest script run against it: deep details fault the call in its settling commit; a model-issued
/// call never stores structured output, so a deep one only goes through the schema check. Unlike upstream, the hooks
/// after the one that returned a deep value get the result without it.
mod aftertool_returning_values_nested_too_deep {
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

    /// How tool `p` is called.
    #[derive(Clone, Copy, PartialEq)]
    enum Call {
        /// By the model.
        Model,
        /// By the model, and a `beforeTool` hook blocks it.
        Blocked,
        /// Through `executeTool()` by tool `caller`, which the model calls.
        Nested,
    }

    #[derive(Clone, Copy)]
    enum Field {
        Details,
        StructuredOutput,
        Both,
    }

    /// What a run left: the tool result entries without the ids and times a run varies, the input and state of the
    /// model-issued call's task and of the nested call's, the nested call's result as the caller got it, and the
    /// host's reports.
    struct Ran {
        results: Vec<JsonValue>,
        task: JsonValue,
        nested_task: Option<JsonValue>,
        nested: Option<JsonValue>,
        reports: Vec<String>,
    }

    /// Run one call of tool `p`, which returns output "x" (and structured output `{}` against the schema `{}` with
    /// `schema`), as `how` says, with an `afterTool` hook that sets `field` of its result to a deep value and one after
    /// it.
    async fn run(field: Field, schema: bool, how: Call) -> Ran {
        let nested = how == Call::Nested;
        let setup = setup();
        let nested_result: Arc<Mutex<Option<JsonValue>>> = Arc::default();
        if nested {
            let nested_result = nested_result.clone();
            add_tool(
                &setup.registry,
                tool(
                    "caller",
                    Arc::new(move |_args, api, call_context| {
                        let nested_result = nested_result.clone();
                        async move {
                            let result = api
                                .execute_tool("p", json!({}), &call_context, None)
                                .await?;
                            *nested_result.lock() = Some(json!({
                                "taskId": result.task_id,
                                "isError": result.is_error,
                                "structuredOutput": result.structured_output,
                                "diagnostics": to_json(&result.diagnostics),
                            }));
                            Ok(ToolReturn::Result(ToolExecutionResult {
                                output: text_output("called"),
                                ..Default::default()
                            }))
                        }
                        .boxed()
                    }),
                    no_extra,
                ),
                None,
            );
        }
        let result = if schema {
            json!({ "output": [{ "type": "text", "text": "x" }], "structuredOutput": {} })
        } else {
            json!({ "output": [{ "type": "text", "text": "x" }] })
        };
        add_tool(
            &setup.registry,
            tool("p", returning(result), |registration| {
                if schema {
                    registration.structured_output_schema = Some(json!({}));
                }
            }),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: Some(Arc::new(move |_call, _api, _context| {
                    let decision = (how == Call::Blocked).then(|| BeforeToolDecision {
                        block: Some("no".to_owned()),
                        ..Default::default()
                    });
                    async move { Ok(decision) }.boxed()
                })),
                after_tool: Some(Arc::new(move |call, result, _api, _context| {
                    if call.call.name != "p" {
                        return async { Ok(None) }.boxed();
                    }
                    let replaced = match field {
                        Field::Details => ToolExecutionResult {
                            details: Some(deep()),
                            ..result
                        },
                        Field::StructuredOutput => ToolExecutionResult {
                            structured_output: Some(deep()),
                            ..result
                        },
                        Field::Both => ToolExecutionResult {
                            details: Some(deep()),
                            structured_output: Some(deep()),
                            ..result
                        },
                    };
                    async move { Ok(Some(replaced)) }.boxed()
                })),
            },
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(|_call, _result, _api, _context| {
                    async { Ok(None) }.boxed()
                })),
            },
            None,
        );
        let called = if nested { "caller" } else { "p" };
        setup
            .faux
            .set_responses(vec![calls(&[(called, json!({}), "c1")]), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        opened.harness.resume().unwrap();
        assert_eq!(
            submit_and_wait(opened.root.as_ref(), "go").await["status"],
            "done"
        );
        let results = all_entries(opened.root.as_ref(), None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .map(|entry| {
                let mut entry = to_json(entry);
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
            .collect();
        let harness = opened.harness.as_ref();
        let task = |id| async move {
            let task = task_json(harness, TaskId(id)).await;
            json!({ "input": task["input"], "state": task["state"] })
        };
        let ran = Ran {
            results,
            task: task(12).await,
            nested_task: if nested { Some(task(14).await) } else { None },
            nested: nested_result.lock().take(),
            reports: setup.reports.lock().iter().map(message).collect(),
        };
        opened.harness.close(&context()).await.unwrap();
        ran
    }

    fn call_input() -> JsonValue {
        json!({ "kind": "model", "assistant": 11, "callId": "c1" })
    }

    fn faulted() -> JsonValue {
        json!({
            "input": call_input(),
            "state": {
                "status": "terminal",
                "outcome": { "status": "faulted", "error": { "message": "Maximum call stack size exceeded" } },
            },
        })
    }

    fn completed() -> JsonValue {
        json!({
            "input": call_input(),
            "state": {
                "status": "terminal",
                "outcome": { "status": "completed", "result": { "kind": "model", "entryId": 13 } },
            },
        })
    }

    fn result_x() -> JsonValue {
        json!({
            "model": [{
                "role": "toolResult",
                "toolCallId": "c1",
                "toolName": "p",
                "content": [{ "type": "text", "text": "x" }],
                "isError": false,
            }],
            "data": { "diagnostics": [] },
            "kind": "pi.tool-result",
        })
    }

    const NO_SCHEMA: &str =
        "Tool p returned structuredOutput but declares no structuredOutputSchema";

    #[tokio::test]
    async fn deep_details_fault_the_call_in_its_settling_commit() {
        let ran = run(Field::Details, false, Call::Model).await;
        assert_eq!(ran.results, Vec::<JsonValue>::new());
        assert_eq!(ran.task, faulted());
        assert_eq!(ran.reports, ["Maximum call stack size exceeded"]);
    }

    #[tokio::test]
    async fn deep_structured_output_of_a_tool_without_a_schema_is_dropped_and_reported() {
        let ran = run(Field::StructuredOutput, false, Call::Model).await;
        assert_eq!(ran.results, [result_x()]);
        assert_eq!(ran.task, completed());
        assert_eq!(ran.reports, [NO_SCHEMA]);
    }

    #[tokio::test]
    async fn deep_structured_output_that_matches_the_schema_is_not_stored_for_a_model_issued_call()
    {
        let ran = run(Field::StructuredOutput, true, Call::Model).await;
        assert_eq!(ran.results, [result_x()]);
        assert_eq!(ran.task, completed());
        assert_eq!(ran.reports, Vec::<String>::new());
    }

    #[tokio::test]
    async fn deep_details_and_structured_output_report_the_missing_schema_then_fault() {
        let ran = run(Field::Both, false, Call::Model).await;
        assert_eq!(ran.results, Vec::<JsonValue>::new());
        assert_eq!(ran.task, faulted());
        assert_eq!(ran.reports, [NO_SCHEMA, "Maximum call stack size exceeded"]);
    }

    /// The caller's tool result and task, which completes whatever its nested call did.
    fn caller_completed(ran: &Ran) {
        assert_eq!(
            ran.results,
            [json!({
                "model": [{
                    "role": "toolResult",
                    "toolCallId": "c1",
                    "toolName": "caller",
                    "content": [{ "type": "text", "text": "called" }],
                    "isError": false,
                }],
                "data": { "diagnostics": [] },
                "kind": "pi.tool-result",
            })]
        );
        assert_eq!(
            ran.task,
            json!({
                "input": call_input(),
                "state": {
                    "status": "terminal",
                    "outcome": { "status": "completed", "result": { "kind": "model", "entryId": 15 } },
                },
            })
        );
    }

    fn nested_input() -> JsonValue {
        json!({
            "kind": "nested",
            "parent": 12,
            "parentCallId": "c1",
            "key": "1",
            "call": { "type": "toolCall", "id": "c1/1", "name": "p", "arguments": {} },
        })
    }

    /// The nested call faulted in its settling commit, and its caller got a `faulted` result.
    fn nested_faulted(ran: &Ran) {
        caller_completed(ran);
        assert_eq!(
            ran.nested_task,
            Some(json!({
                "input": nested_input(),
                "state": {
                    "status": "terminal",
                    "outcome": { "status": "faulted", "error": { "message": "Maximum call stack size exceeded" } },
                },
            }))
        );
        assert_eq!(
            ran.nested,
            Some(json!({
                "taskId": 14,
                "isError": true,
                "structuredOutput": null,
                "diagnostics": [{
                    "severity": "error",
                    "code": "faulted",
                    "message": "Tool p failed: Maximum call stack size exceeded",
                }],
            }))
        );
        assert_eq!(ran.reports, ["Maximum call stack size exceeded"]);
    }

    #[tokio::test]
    async fn deep_details_of_a_nested_call_fault_it() {
        nested_faulted(&run(Field::Details, false, Call::Nested).await);
    }

    #[tokio::test]
    async fn deep_structured_output_of_a_nested_call_that_matches_the_schema_faults_it() {
        nested_faulted(&run(Field::StructuredOutput, true, Call::Nested).await);
    }

    #[tokio::test]
    async fn deep_structured_output_of_a_nested_call_without_a_schema_gives_way_to_the_output() {
        let ran = run(Field::StructuredOutput, false, Call::Nested).await;
        caller_completed(&ran);
        assert_eq!(
            ran.nested_task,
            Some(json!({
                "input": nested_input(),
                "state": { "status": "terminal", "outcome": { "status": "completed", "result": { "kind": "nested" } } },
            }))
        );
        assert_eq!(
            ran.nested,
            Some(json!({
                "taskId": 14,
                "isError": true,
                "structuredOutput": "x",
                "diagnostics": [{ "severity": "error", "code": "invalid_structured_output", "message": NO_SCHEMA }],
            }))
        );
        assert_eq!(ran.reports, Vec::<String>::new());
    }

    #[tokio::test]
    async fn deep_details_on_a_blocked_call_s_result_fault_it() {
        let ran = run(Field::Details, false, Call::Blocked).await;
        assert_eq!(ran.results, Vec::<JsonValue>::new());
        assert_eq!(ran.task, faulted());
        assert_eq!(ran.reports, ["Maximum call stack size exceeded"]);
    }

    #[tokio::test]
    async fn deep_structured_output_on_a_blocked_call_s_result_is_dropped() {
        let ran = run(Field::StructuredOutput, false, Call::Blocked).await;
        assert_eq!(
            ran.results,
            [json!({
                "model": [{
                    "role": "toolResult",
                    "toolCallId": "c1",
                    "toolName": "p",
                    "content": [{ "type": "text", "text": "<harness>\n[error] Tool call blocked: no\n</harness>" }],
                    "isError": true,
                }],
                "data": { "diagnostics": [{ "severity": "error", "code": "blocked", "message": "Tool call blocked: no" }] },
                "kind": "pi.tool-result",
            })]
        );
        assert_eq!(ran.task, completed());
        assert_eq!(ran.reports, Vec::<String>::new());
    }
}
