use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs::entries::{RESET_ENTRY, TOOL_RESULT_ENTRY};
use pi_durable_rs::harness::agent::RangeError;
use pi_durable_rs::harness::define::define_tool;
use pi_durable_rs::harness::generation::GENERATION_TASK;
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::live::LIVE_DOC;
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    AfterFailedRun, AgentChange, CommitValue, Conversation, ConversationCreateOptions,
    GenerationHooks, Harness, PartialProgressPolicy, SubmissionDraft, ToolControl,
    ToolExecutionResult, ToolHooks, ToolRegistration, ToolReplay, ToolReturn, YieldHookResult,
    downcast_commit,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable_rs::types::Session;
use pi_durable_rs::types::{
    CommitResult, ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord,
    Cursor, DocArgs, DocumentAddress, DocumentId, DocumentPoint, DocumentQuery, DocumentRecord,
    EntryId, EntryQuery, EntryRecord, HeadMarker, Page, Seq, Storage, StorageWrite, StoredDocument,
    StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
    Tx,
};
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{AssistantMessage, Message, StopReason};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{Property, obj};
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, text_of,
};
use crate::harness_support::{add_hooks, add_tool};
use crate::session_support::{assert_match_object, context};
use crate::task_support::{aborted, deferred};

/// `value` with its numbers as JavaScript writes them, so `1000.0` equals `1000`.
fn js(value: &JsonValue) -> JsonValue {
    serde_json::from_str(&pi_durable_rs_js::stringify(value)).unwrap()
}

type Execute = pi_durable_rs::harness::types::ToolExecute;

fn tool(name: &str, execute: Execute) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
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

/// `async () => ({ output: [] })`, after `before`.
fn output_after<F>(before: F) -> Execute
where
    F: Fn() -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync + 'static,
{
    Arc::new(move |_args, _api, _call_context| {
        let before = before();
        async move {
            before.await?;
            Ok(ToolReturn::Result(ToolExecutionResult {
                output: Some(Vec::new().into()),
                ..Default::default()
            }))
        }
        .boxed()
    })
}

fn noop() -> Execute {
    output_after(|| async { Ok(()) }.boxed())
}

/// A tool-calling answer with one `noop` call.
fn round(id: &str) -> FauxResponseStep {
    round_message("noop", id).into()
}

fn round_message(name: &str, id: &str) -> AssistantMessage {
    faux_assistant_message(
        faux_tool_call(
            name,
            Default::default(),
            FauxToolCallOptions {
                id: Some(id.to_owned()),
            },
        ),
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

fn draft(value: JsonValue) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

fn max_turns(value: Option<f64>) -> AgentChange {
    AgentChange {
        max_turns: Some(value),
        ..AgentChange::default()
    }
}

struct Limited {
    setup: ChatSetup,
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
}

/// A chat with a `noop` tool and the given turn limit.
async fn limited(max: Option<f64>, configure: Option<&dyn Fn(&ChatSetup)>) -> Limited {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    add_tool(&setup.registry, tool("noop", noop()), None);
    if let Some(configure) = configure {
        configure(&setup);
    }
    let OpenedChat { harness, root } = open_chat(
        Arc::new(MemoryStorage::new()),
        &setup,
        OpenChatOptions::default(),
    )
    .await
    .unwrap();
    if let Some(max) = max {
        root.configure(max_turns(Some(max)), &context())
            .await
            .unwrap();
    }
    Limited {
        setup,
        harness,
        root,
    }
}

async fn last_kind(root: &dyn Conversation) -> Option<String> {
    all_entries(root, None)
        .await
        .unwrap()
        .last()
        .map(|entry| entry.kind.clone())
}

async fn settle(submission: &dyn pi_durable_rs::harness::types::Submission) -> JsonValue {
    js(&serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap())
}

async fn submit_and_settle(root: &dyn Conversation, submission: SubmissionDraft) -> JsonValue {
    let submission = root.submit(submission, &context()).await.unwrap();
    settle(submission.as_ref()).await
}

async fn live(harness: &dyn Harness, id: ConversationId) -> Option<JsonValue> {
    harness
        .snapshot(&LIVE_DOC.erased(), DocArgs::owned(id), &context())
        .await
        .unwrap()
        .map(|value| js(&value.to_value()))
}

fn ids(ids: &[SubmissionId]) -> JsonValue {
    serde_json::to_value(ids).unwrap()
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

/// A wrapper of the SQLite storage: once killed, every call hangs. Shared with the tests of other crashes.
pub(crate) struct KillableStorage {
    pub(crate) inner: Arc<dyn Storage>,
    pub(crate) dead: AtomicBool,
}

impl KillableStorage {
    async fn alive(&self) {
        if self.dead.load(Ordering::SeqCst) {
            futures::future::pending::<()>().await;
        }
    }

    /// A crash: every later storage call hangs, so the Harness writes nothing more, not even what a close writes for
    /// the tasks it stops. `killed` closes the storage under it once the test ends.
    pub(crate) fn kill(&self, killed: &Killed) {
        self.dead.store(true, Ordering::SeqCst);
        killed.0.lock().push(self.inner.clone());
    }
}

/// Storages of killed Harnesses, never closed by them: closed when the test ends.
#[derive(Default)]
pub(crate) struct Killed(Mutex<Vec<Arc<dyn Storage>>>);

impl Killed {
    pub(crate) async fn close(&self) {
        let storages: Vec<_> = self.0.lock().drain(..).collect();
        for storage in storages {
            let _ = storage.close(&context()).await;
        }
    }
}

/// A chat over killable SQLite storage.
pub(crate) struct Killable {
    pub(crate) harness: Arc<dyn Harness>,
    pub(crate) root: Arc<dyn Conversation>,
    pub(crate) storage: Arc<KillableStorage>,
}

impl Killable {
    /// A crash of the chat's Harness, as [`KillableStorage::kill`].
    pub(crate) fn kill(&self, killed: &Killed) {
        self.storage.kill(killed);
    }

    /// The chat with its Harness scheduling.
    pub(crate) fn resumed(self) -> Killable {
        self.harness.resume().unwrap();
        self
    }
}

/// Open a chat over the SQLite file at `path`, not yet scheduling; `kill()` simulates a crash.
pub(crate) async fn open_killable(path: &std::path::Path, setup: &ChatSetup) -> Killable {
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
    Killable {
        harness: opened.harness,
        root: opened.root,
        storage,
    }
}

#[async_trait]
impl Storage for KillableStorage {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.alive().await;
        self.inner.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        // The Session publishes stored commits directly, also after the kill.
        self.inner.publishing(publish, publish_context)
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
        id: DocumentId,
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

mod turn_limit {
    use super::*;

    #[tokio::test]
    async fn ends_a_run_after_the_tool_round_that_reaches_the_limit_like_a_failure() {
        let Limited {
            setup,
            harness,
            root,
        } = limited(Some(1.0), None).await;
        setup.faux.set_responses(vec![round("c1"), done()]);
        let submission = root.submit(input("go"), &context()).await.unwrap();
        assert_match_object(
            &settle(submission.as_ref()).await,
            &json!({ "status": "unanswered", "reason": "turn_limit", "detail": "1 turn" }),
        );
        assert_eq!(setup.faux.state.lock().call_count, 1);
        // The transcript ends with the round's results; the generation completed, so nothing is reported.
        assert_eq!(
            last_kind(root.as_ref()).await.as_deref(),
            Some(TOOL_RESULT_ENTRY.kind.as_str())
        );
        assert_match_object(
            &live(harness.as_ref(), root.id()).await.unwrap()["runFailure"],
            &json!({ "reason": "turn_limit", "inputs": ids(&[submission.id()]) }),
        );
        let conversation_id = root.id();
        let generations = harness_commit(harness.as_ref(), move |tx| {
            async move {
                let query = TaskQuery {
                    conversation_id: Some(conversation_id),
                    ..TaskQuery::default()
                };
                Ok(tx.scan_tasks(query, 20, None).await?.items)
            }
            .boxed()
        })
        .await;
        let generation = generations
            .iter()
            .find(|task| task.kind == GENERATION_TASK.definition.name)
            .expect("a generation");
        assert_match_object(
            &js(&serde_json::to_value(&generation.state).unwrap()),
            &json!({ "status": "terminal", "outcome": { "status": "completed" } }),
        );
        assert!(setup.reports.lock().is_empty());
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn counts_tool_rounds_only_a_run_answers_below_its_limit_and_an_answer_at_the_limit_settles_done()
     {
        let Limited {
            setup,
            harness,
            root,
        } = limited(Some(2.0), None).await;
        setup
            .faux
            .set_responses(vec![round("c1"), done(), round("c2"), round("c3"), done()]);
        assert_eq!(
            submit_and_settle(root.as_ref(), input("one")).await["status"],
            "done"
        );
        // A new run starts with a fresh budget.
        let second = submit_and_settle(root.as_ref(), input("two")).await;
        assert_match_object(
            &second,
            &json!({ "status": "unanswered", "reason": "turn_limit", "detail": "2 turns" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_onyield_at_the_limit_and_a_continuation_starts_the_count_over() {
        let yields = Arc::new(AtomicUsize::new(0));
        let counted = yields.clone();
        let Limited {
            setup,
            harness,
            root,
        } = limited(
            Some(2.0),
            Some(&move |chat: &ChatSetup| {
                let counted = counted.clone();
                add_hooks(
                    &chat.registry,
                    &*GENERATION_TASK,
                    GenerationHooks {
                        on_yield: Some(Arc::new(move |_answer, _api, _hook_context| {
                            let first = counted.fetch_add(1, Ordering::SeqCst) == 0;
                            async move {
                                Ok(first.then(|| YieldHookResult::Continue {
                                    continue_: serde_json::from_value(json!("keep going")).unwrap(),
                                }))
                            }
                            .boxed()
                        })),
                        ..GenerationHooks::default()
                    },
                    None,
                );
            }),
        )
        .await;
        // Round (1 turn), answer: the continuation resets the count; then two rounds reach the limit.
        setup
            .faux
            .set_responses(vec![round("c1"), done(), round("c2"), round("c3"), done()]);
        let settled = submit_and_settle(root.as_ref(), input("go")).await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "turn_limit" }),
        );
        assert_eq!(yields.load(Ordering::SeqCst), 1);
        assert_eq!(setup.faux.state.lock().call_count, 4);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn settles_a_steer_that_joined_the_run_at_an_earlier_round_with_turn_limit_too() {
        let gate = deferred::<()>();
        let started = deferred::<()>();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let (held, reached) = (gate.clone(), started.clone());
        add_tool(
            &setup.registry,
            tool(
                "noop",
                output_after(move || {
                    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                    let (held, reached) = (held.clone(), reached.clone());
                    async move {
                        if first {
                            reached.resolve(());
                            held.promise.await?;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            None,
        );
        let OpenedChat { harness, root } = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        root.configure(max_turns(Some(2.0)), &context())
            .await
            .unwrap();
        setup
            .faux
            .set_responses(vec![round("c1"), round("c2"), done()]);
        let first = root.submit(input("go"), &context()).await.unwrap();
        started.promise.clone().await.unwrap();
        let steer = root
            .submit(
                draft(json!({ "type": "input", "content": "also this", "whenBusy": "steer" })),
                &context(),
            )
            .await
            .unwrap();
        gate.resolve(());
        for submission in [&first, &steer] {
            assert_match_object(
                &settle(submission.as_ref()).await,
                &json!({ "status": "unanswered", "reason": "turn_limit", "detail": "2 turns" }),
            );
        }
        assert_eq!(
            live(harness.as_ref(), root.id()).await.unwrap()["runFailure"]["inputs"],
            ids(&[first.id(), steer.id()])
        );
        assert_eq!(setup.faux.state.lock().call_count, 2);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_items_queued_during_the_last_round_to_afterfailedrun() {
        for policy in [
            AfterFailedRun::Keep,
            AfterFailedRun::Continue,
            AfterFailedRun::Withdraw,
        ] {
            let gate = deferred::<()>();
            let started = deferred::<()>();
            let setup = chat_setup(RegisterFauxProviderOptions::default());
            setup.settings.lock().after_failed_run = Some(policy);
            let (held, reached) = (gate.clone(), started.clone());
            add_tool(
                &setup.registry,
                tool(
                    "noop",
                    output_after(move || {
                        let (held, reached) = (held.clone(), reached.clone());
                        async move {
                            reached.resolve(());
                            held.promise.await?;
                            Ok(())
                        }
                        .boxed()
                    }),
                ),
                None,
            );
            setup.faux.set_responses(vec![round("c1"), done()]);
            let OpenedChat { harness, root } = open_chat(
                Arc::new(MemoryStorage::new()),
                &setup,
                OpenChatOptions::default(),
            )
            .await
            .unwrap();
            root.configure(max_turns(Some(1.0)), &context())
                .await
                .unwrap();
            let first = root.submit(input("go"), &context()).await.unwrap();
            started.promise.clone().await.unwrap();
            let steer = root
                .submit(
                    draft(json!({ "type": "input", "content": "also", "whenBusy": "followUp" })),
                    &context(),
                )
                .await
                .unwrap();
            gate.resolve(());
            assert_eq!(settle(first.as_ref()).await["status"], "unanswered");
            harness.wait_for_idle(&context()).await.unwrap();
            let queued =
                js(&serde_json::to_value(steer.status(&context()).await.unwrap()).unwrap());
            match policy {
                AfterFailedRun::Keep => assert_eq!(queued["status"], "queued"),
                AfterFailedRun::Continue => assert_eq!(queued["status"], "done"),
                AfterFailedRun::Withdraw => assert_match_object(
                    &queued,
                    &json!({ "status": "unanswered", "reason": "run_failed" }),
                ),
            }
            harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn applies_a_changed_limit_at_the_end_of_the_round_null_removes_it() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let root_cell: Arc<Mutex<Option<Arc<dyn Conversation>>>> = Arc::default();
        let rounds = Arc::new(AtomicUsize::new(0));
        let lowered = root_cell.clone();
        add_tool(
            &setup.registry,
            tool(
                "noop",
                output_after(move || {
                    let rounds = rounds.fetch_add(1, Ordering::SeqCst) + 1;
                    let root = lowered.lock().clone();
                    async move {
                        // Lowered during the second round: that round ends the run.
                        if rounds == 2 {
                            root.expect("the root")
                                .configure(max_turns(Some(1.0)), &context())
                                .await?;
                        }
                        Ok(())
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup
            .faux
            .set_responses(vec![round("c1"), round("c2"), round("c3"), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let root = opened.root.clone();
        *root_cell.lock() = Some(root.clone());
        root.configure(max_turns(Some(5.0)), &context())
            .await
            .unwrap();
        let settled = submit_and_settle(root.as_ref(), input("go")).await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "turn_limit", "detail": "2 turns" }),
        );
        root.configure(max_turns(None), &context()).await.unwrap();
        assert_eq!(root.agent(&context()).await.unwrap().max_turns, None);
        setup
            .faux
            .set_responses(vec![round("c4"), round("c5"), done()]);
        assert_eq!(
            submit_and_settle(root.as_ref(), input("again")).await["status"],
            "done"
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_limit_that_is_not_an_integer_1_or_more() {
        let Limited { harness, root, .. } = limited(None, None).await;
        for value in [0.0, -1.0, 1.5, f64::NAN, f64::INFINITY] {
            let error = root
                .configure(max_turns(Some(value)), &context())
                .await
                .expect_err("an invalid limit");
            assert!(error.downcast_ref::<RangeError>().is_some(), "{error}");
        }
        root.configure(max_turns(Some(3.0)), &context())
            .await
            .unwrap();
        assert_eq!(root.agent(&context()).await.unwrap().max_turns, Some(3.0));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lets_terminate_settle_done_at_the_limit_and_writes_a_handoff_s_reset_before_ending() {
        let Limited {
            setup,
            harness,
            root,
        } = limited(
            Some(1.0),
            Some(&|chat: &ChatSetup| {
                add_hooks(
                    &chat.registry,
                    &*TOOL_TASK,
                    ToolHooks {
                        before_tool: None,
                        after_tool: Some(Arc::new(|call, result, _api, _hook_context| {
                            let control = if call.call.id == "t" {
                                ToolControl {
                                    terminate: Some(true),
                                    ..ToolControl::default()
                                }
                            } else {
                                ToolControl {
                                    handoff: Some("fresh".to_owned()),
                                    ..ToolControl::default()
                                }
                            };
                            async move {
                                Ok(Some(ToolExecutionResult {
                                    control: Some(control),
                                    ..result
                                }))
                            }
                            .boxed()
                        })),
                    },
                    None,
                );
            }),
        )
        .await;
        setup
            .faux
            .set_responses(vec![round("t"), round("h"), done()]);
        assert_eq!(
            submit_and_settle(root.as_ref(), input("one")).await["status"],
            "done"
        );
        let handed_off = submit_and_settle(root.as_ref(), input("two")).await;
        assert_match_object(
            &handed_off,
            &json!({ "status": "unanswered", "reason": "turn_limit" }),
        );
        let resets: Vec<String> = all_entries(root.as_ref(), None)
            .await
            .unwrap()
            .iter()
            .filter(|entry| RESET_ENTRY.is(Some(entry)))
            .map(
                |entry| match entry.model.as_ref().and_then(|model| model.first()) {
                    Some(Message::User(user)) => serde_json::to_value(&user.content)
                        .unwrap()
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    other => panic!("a reset's user message, got {other:?}"),
                },
            )
            .collect();
        assert_eq!(resets, ["fresh"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn is_resumed_by_a_continue_with_a_fresh_budget_on_the_round_s_results() {
        let Limited {
            setup,
            harness,
            root,
        } = limited(Some(1.0), None).await;
        let continued: Arc<Mutex<Option<String>>> = Arc::default();
        let seen = continued.clone();
        setup.faux.set_responses(vec![
            round("c1"),
            FauxResponseStep::factory(move |request, _options, _state, _model| {
                *seen.lock() = request.messages.last().map(|message| {
                    serde_json::to_value(message).unwrap()["role"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                });
                Ok(faux_assistant_message(
                    faux_text("finished"),
                    FauxAssistantMessageOptions::default(),
                ))
            }),
        ]);
        // The body runs on the core: `pi.live` is read before the continue's run, which the faux provider answers at
        // once, commits its end.
        let on_core = harness.clone();
        on_core
            .run_on_core(move || async move {
                submit_and_settle(root.as_ref(), input("go")).await;
                let resumed = root
                    .submit(draft(json!({ "type": "continue" })), &context())
                    .await
                    .unwrap();
                assert_eq!(
                    live(harness.as_ref(), root.id()).await.unwrap()["run"]["turns"],
                    json!(0)
                );
                let settled = settle(resumed.as_ref()).await;
                if settled["status"] != "done" || settled["type"] == "write" {
                    panic!("Unexpected {}", settled["status"]);
                }
                let answer = all_entries(root.as_ref(), None)
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|entry| json!(entry.id) == settled["answer"]);
                assert_eq!(
                    text_of(
                        answer
                            .as_ref()
                            .and_then(|entry| entry.model.as_ref()?.first())
                    )
                    .as_deref(),
                    Some("finished")
                );
                assert_eq!(continued.lock().as_deref(), Some("toolResult"));
                harness.close(&context()).await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn is_inherited_by_forks_and_children_which_may_set_their_own() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let child: Arc<Mutex<Option<ConversationId>>> = Arc::default();
        let spawned_id = child.clone();
        add_tool(
            &setup.registry,
            tool(
                "spawn",
                Arc::new(move |_args, api, call_context| {
                    let spawned_id = spawned_id.clone();
                    async move {
                        let task_id = api.task_id();
                        let value = api
                            .commit(
                                Box::new(move |tx| {
                                    async move {
                                        let record = tx
                                            .create_conversation(ConversationOwnership::Task {
                                                task_id,
                                            })
                                            .await?;
                                        Ok(Box::new(record.id) as CommitValue)
                                    }
                                    .boxed()
                                }),
                                &call_context,
                                None,
                            )
                            .await?;
                        *spawned_id.lock() =
                            Some(downcast_commit::<ConversationId>(value).expect("an ID"));
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(Vec::new().into()),
                            ..Default::default()
                        }))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        setup
            .faux
            .set_responses(vec![round_message("spawn", "c1").into(), done()]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        root.configure(max_turns(Some(4.0)), &context())
            .await
            .unwrap();
        submit_and_settle(root.as_ref(), input("go")).await;
        let child = child.lock().expect("a child");
        let spawned = harness
            .conversation(child, &context())
            .await
            .unwrap()
            .expect("the child");
        assert_eq!(
            spawned.agent(&context()).await.unwrap().max_turns,
            Some(4.0)
        );
        let at = all_entries(root.as_ref(), None)
            .await
            .unwrap()
            .last()
            .unwrap()
            .id;
        let fork = root
            .fork(
                at,
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(fork.agent(&context()).await.unwrap().max_turns, Some(4.0));
        let own = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: Some(max_turns(Some(2.0))),
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(own.agent(&context()).await.unwrap().max_turns, Some(2.0));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_stored_count_across_a_restart() {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-turns-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        {
            let mut settings = setup.settings.lock();
            settings.progress = Some(PartialProgressPolicy {
                partial_interval_ms: None,
                output_interval_ms: Some(0.0),
                persist_within_ms: Some(0.0),
            });
        }
        let started = deferred::<()>();
        let runs = Arc::new(AtomicUsize::new(0));
        let (counted, reached) = (runs.clone(), started.clone());
        let mut noop = tool(
            "noop",
            Arc::new(move |_args, _api, call_context| {
                let run = counted.fetch_add(1, Ordering::SeqCst) + 1;
                let reached = reached.clone();
                async move {
                    if run == 2 {
                        reached.resolve(());
                        return aborted(call_context.abort_signal().unwrap().clone()).await;
                    }
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(Vec::new().into()),
                        ..Default::default()
                    }))
                }
                .boxed()
            }),
        );
        noop.replay = Some(ToolReplay::Safe);
        add_tool(&setup.registry, define_tool(noop), None);
        setup
            .faux
            .set_responses(vec![round("c1"), round("c2"), done()]);
        let inner: Arc<dyn Storage> = Arc::new(
            open_node_sqlite_storage(&path, Default::default())
                .await
                .unwrap(),
        );
        let storage = Arc::new(KillableStorage {
            inner: inner.clone(),
            dead: AtomicBool::new(false),
        });
        let first = open_chat(storage.clone(), &setup, OpenChatOptions::default())
            .await
            .unwrap();
        first
            .root
            .configure(max_turns(Some(2.0)), &context())
            .await
            .unwrap();
        let id = first
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        started.promise.clone().await.unwrap();
        assert_eq!(
            live(first.harness.as_ref(), first.root.id()).await.unwrap()["run"]["turns"],
            json!(2)
        );
        storage.dead.store(true, Ordering::SeqCst);

        // The replay-safe call runs again after reopen; the stored count still ends the run at this round.
        runs.store(0, Ordering::SeqCst);
        let second = open_chat(
            Arc::new(
                open_node_sqlite_storage(&path, Default::default())
                    .await
                    .unwrap(),
            ),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        // The resume and the read run on the Harness's core: `pi.live` is read before the resumed run ends.
        let (harness, root_id) = (second.harness.clone(), second.root.id());
        let turns = second
            .harness
            .run_on_core(move || async move {
                harness.resume().unwrap();
                live(harness.as_ref(), root_id).await.unwrap()["run"]["turns"].clone()
            })
            .await;
        assert_eq!(turns, json!(2));
        let submission = second
            .harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("the submission");
        assert_match_object(
            &settle(submission.as_ref()).await,
            &json!({ "status": "unanswered", "reason": "turn_limit", "detail": "2 turns" }),
        );
        second.harness.close(&context()).await.unwrap();
        // Close the killed storage.
        let _ = inner.close(&context()).await;
    }
}
