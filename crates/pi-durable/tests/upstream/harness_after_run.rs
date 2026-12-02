//! Port of packages/durable/test/harness-after-run.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`). A probe's fields are shared cells, so
//!   the task, the hooks and the test change them as upstream assigns them.
//! - `openKillable()`'s Proxy is `crate::harness_turn_limit::KillableStorage`: once killed, every storage call hangs.
//!   The killed storages are closed when the test ends ([`Killed`]), as upstream's `afterEach` closes them.
//!   Temporary directories are `tempfile` directories, removed when the test ends.
//! - The Harness's work runs as tokio tasks, so `eventually()` polls in real time (`crate::chat_support::wait_for`),
//!   and `settled(promise)` gives the Harness 20 ms before it checks ([`settles`]).
//! - `pi.live`, task records and report infos are compared as JSON; `RunSummary` values as structs.
//! - "reports broken requests and hooks and creates the rest": a hook request's input is a `JsonValue` and
//!   `HookTasks.tasks` a `Vec`, so Rust cannot express the request whose input holds a function or the hook that
//!   returns `{ tasks: "x" }`. The test leaves out both, and with them the rejection "Value contains a non-JSON
//!   function; expected strict JSON" and the report against `not-a-list`; the other rejections and reports are as
//!   upstream's.
//! - "lets a hook read the run's history": the hook records the kind of `api.entry(run.answer)`, and the test checks
//!   it after the run, where upstream's hook asserts it inside.
//! - `endRun`'s draft is a chord tracker's change over the test's `pi.live` value, and its transaction a real one of
//!   a fresh Session, where upstream passes a stub: the runs have no inputs, so neither settles a submission.

use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chord::delta::{Json, track};
use futures::FutureExt;
use futures::future::{BoxFuture, MaybeDone, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::FauxResponseStep;
use pi_ai::types::{Message, UserMessageContent};
use pi_durable::harness::compaction::COMPACTION_TASK;
use pi_durable::harness::define::{define_extension, hook, hook_task};
use pi_durable::harness::generation::{GENERATION_TASK, HookTaskRequestsRejected};
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::inbox::INBOX_DOC;
use pi_durable::harness::live::{LIVE_DOC, RunEnd, RunFailureReason, end_run};
use pi_durable::harness::types::{
    AfterRunHook, AgentChange, AnyTask, CompactDecision, CompactionHooks, CompactionSettings,
    Conversation, ConversationCreateOptions, ConversationHandle, Extension, GenerationHooks,
    Harness, HookTask, HookTasks, PartialProgressPolicy, RunSummary, RunSummaryReason,
    TaskInspectionState, ToolReturn, YieldHookResult,
};
use pi_durable::session::session::create_session;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationOwnership, DocArgs, EntryDraft, EntryId, EntryQuery, EntryRecord, PhaseHandler,
    ScanOrder, Session, Storage, Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership,
    TaskQuery, Tx,
};
use pi_js::AbortReason;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{ChatSetup, OpenChatOptions, all_entries, open_chat, text_of, wait_for};
use crate::harness_inbox::{
    answer, calls, input, json_of, open, setup, streaming_setup, submit, tool, tool_result, wait,
};
use crate::harness_turn_limit::KillableStorage;
use crate::session_support::{assert_match_object, context, message, plain_error, tx_change};
use crate::task_support::{
    Deferred, aborted, aborted_without_reason, completed, deferred, settled,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-after-run-")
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
    /// Simulate a crash: every later storage call hangs, so nothing more lands.
    fn kill(&self, killed: &Killed) {
        self.storage.dead.store(true, Ordering::SeqCst);
        killed.0.lock().push(self.storage.inner.clone());
    }
}

/// Open a chat over SQLite at `path`; `kill()` simulates a crash.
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
    Killable {
        harness: opened.harness,
        root: opened.root,
        storage,
    }
}

/// Admitted in the after-run task's commit, before its own entry.
type Admit = Arc<
    dyn for<'t> Fn(
            Arc<dyn ConversationHandle>,
            &'t dyn Tx,
        ) -> BoxFuture<'t, Result<(), AbortReason>>
        + Send
        + Sync,
>;

/// What the after-run task and hook of a test did, and how they behave.
#[derive(Default)]
struct Probe {
    /// Labels of the after-run task's runs, in order, reruns included.
    runs: Mutex<Vec<String>>,
    /// Summaries the `afterRun` hook was asked with.
    asked: Mutex<Vec<RunSummary>>,
    aborted: AtomicUsize,
    /// Holds every run of the after-run task until resolved.
    gate: Mutex<Option<Deferred>>,
    /// Holds the hook until resolved.
    hook_gate: Mutex<Option<Deferred>>,
    /// Admitted in the after-run task's commit, before its own entry.
    admit: Mutex<Option<Admit>>,
}

impl Probe {
    fn runs(&self) -> Vec<String> {
        self.runs.lock().clone()
    }

    fn asked(&self) -> Vec<RunSummary> {
        self.asked.lock().clone()
    }

    fn aborted(&self) -> usize {
        self.aborted.load(Ordering::SeqCst)
    }

    fn set_gate(&self, gate: Option<Deferred>) {
        *self.gate.lock() = gate;
    }

    fn set_hook_gate(&self, gate: Option<Deferred>) {
        *self.hook_gate.lock() = gate;
    }

    /// Resolve the gate of the after-run task.
    fn open_gate(&self) {
        if let Some(gate) = self.gate.lock().as_ref() {
            gate.resolve(());
        }
    }
}

fn probe() -> Arc<Probe> {
    Arc::new(Probe::default())
}

/// `Tests.definition`: records its run, waits for the gate, then appends a `test.tests` entry and completes.
fn tests_definition(state: &Arc<Probe>) -> TaskDefinition<JsonValue, JsonValue, JsonValue, ()> {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    let in_run = state.clone();
    phases.insert(
        "run".to_owned(),
        Arc::new(move |task, runtime, ctx| {
            let state = in_run.clone();
            async move {
                let label = task.input["label"].as_str().expect("a label").to_owned();
                state.runs.lock().push(label.clone());
                let gate = state.gate.lock().clone();
                if let Some(gate) = gate {
                    tokio::select! {
                        settled = gate.promise.clone() => settled?,
                        rejected = aborted::<()>(runtime.signal()) => rejected?,
                    }
                }
                let admit = state.admit.lock().clone();
                let handle = match admit {
                    None => None,
                    Some(_) => {
                        runtime
                            .conversation(runtime.conversation_id(), &ctx)
                            .await?
                    }
                };
                let conversation_id = runtime.conversation_id();
                runtime
                    .commit(
                        Box::new(move |tx, _current| {
                            async move {
                                if let Some(admit) = admit {
                                    admit(handle.expect("the task's conversation"), tx).await?;
                                }
                                tx.append_entry(
                                    conversation_id,
                                    EntryDraft {
                                        data: Some(json!(label)),
                                        ..EntryDraft::new("test.tests")
                                    },
                                )
                                .await?;
                                Ok(Some(completed(json!(label))))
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
    let in_abort = state.clone();
    TaskDefinition {
        name: "test.run-tests".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(move |_task, runtime, ctx| {
            in_abort.aborted.fetch_add(1, Ordering::SeqCst);
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(aborted_without_reason())) }.boxed()
                        }),
                        &ctx,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
        migrate: None,
        hooks: None,
    }
}

/// The after-run task.
fn tests_task(state: &Arc<Probe>) -> JsonTask {
    define_task(tests_definition(state)).expect("a valid task")
}

/// `hookTask(Tests, { label })`.
fn tests_request(tests: &JsonTask, label: &str) -> Result<HookTask, AbortReason> {
    hook_task(tests.clone(), json!({ "label": label })).map_err(AbortReason::error)
}

/// An `afterRun` hook.
fn after_run(
    handler: impl Fn(RunSummary, Context) -> BoxFuture<'static, Result<Option<HookTasks>, AbortReason>>
    + Send
    + Sync
    + 'static,
) -> AfterRunHook {
    Arc::new(move |run, _api, ctx| handler(run, ctx))
}

use chord::context::Context;

/// Install an extension.
fn install_extension(setup: &ChatSetup, extension: Extension) {
    setup
        .registry
        .install(Arc::new(define_extension(extension)))
        .unwrap();
}

/// `defineExtension({ name, tasks, hooks: [hook(GenerationTask, hooks)] })`.
fn generation_extension(name: &str, tasks: Vec<AnyTask>, hooks: GenerationHooks) -> Extension {
    let mut extension = Extension::new(name);
    if !tasks.is_empty() {
        extension.tasks = Some(tasks);
    }
    extension.hooks = Some(vec![hook(&GENERATION_TASK, hooks)]);
    extension
}

/// Install the after-run extension: its task and an `afterRun` hook, by default asking for one task per run. Returns
/// the task.
fn install(setup: &ChatSetup, state: &Arc<Probe>, handler: Option<AfterRunHook>) -> JsonTask {
    let tests = tests_task(state);
    let handler = handler.unwrap_or_else(|| {
        let (state, tests) = (state.clone(), tests.clone());
        after_run(move |run, _ctx| {
            let (state, tests) = (state.clone(), tests.clone());
            async move {
                state.asked.lock().push(run);
                let hook_gate = state.hook_gate.lock().clone();
                if let Some(gate) = hook_gate {
                    gate.promise.clone().await?;
                }
                let label = format!("run {}", state.asked.lock().len());
                Ok(Some(HookTasks {
                    tasks: vec![tests_request(&tests, &label)?],
                }))
            }
            .boxed()
        })
    });
    install_extension(
        setup,
        generation_extension(
            "after-run",
            vec![AnyTask::new(tests.clone())],
            GenerationHooks {
                after_run: Some(handler),
                ..GenerationHooks::default()
            },
        ),
    );
    tests
}

/// A tool whose calls return `result`.
fn returning(
    name: &str,
    description: &str,
    result: JsonValue,
) -> pi_durable::harness::types::ToolRegistration {
    tool(
        name,
        description,
        Arc::new(move |_, _, _| {
            let result = tool_result(result.clone());
            async move { Ok(ToolReturn::Result(result)) }.boxed()
        }),
    )
}

fn handed_off() -> JsonValue {
    json!({
        "output": [{ "type": "text", "text": "handed off" }],
        "control": { "terminate": true, "handoff": "fresh start" },
    })
}

/// The `tools` extension: `edit`, `finish` (terminates), `handoff` (terminates in a new context).
fn tools() -> Extension {
    let mut extension = Extension::new("tools");
    extension.tools = Some(vec![
        returning(
            "edit",
            "Edit a file",
            json!({ "output": [{ "type": "text", "text": "edited" }] }),
        ),
        returning(
            "finish",
            "End the run",
            json!({ "output": [{ "type": "text", "text": "finished" }], "control": { "terminate": true } }),
        ),
        returning("handoff", "End the run in a new context", handed_off()),
    ]);
    extension
}

fn call(name: &str, id: &str) -> FauxResponseStep {
    calls(&[(name, id)]).into()
}

fn done(text: &str) -> FauxResponseStep {
    answer(text).into()
}

fn kind_of(entries: &[EntryRecord], kind: &str) -> Vec<EntryRecord> {
    entries
        .iter()
        .filter(|entry| entry.kind == kind)
        .cloned()
        .collect()
}

fn first_of(entries: &[EntryRecord], kind: &str) -> EntryId {
    kind_of(entries, kind).first().expect("an entry").id
}

fn last_of(entries: &[EntryRecord], kind: &str) -> EntryId {
    kind_of(entries, kind).last().expect("an entry").id
}

/// Texts of the user messages of the conversation's entries, in order.
fn user_texts(entries: &[EntryRecord]) -> Vec<String> {
    entries
        .iter()
        .flat_map(|entry| entry.model.iter().flatten())
        .filter(|message| matches!(message, Message::User(_)))
        .map(|message| text_of(Some(message)).unwrap_or_default())
        .collect()
}

/// Kinds of the entries other than `pi.system`.
fn kinds_without_system(entries: &[EntryRecord]) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| entry.kind != "pi.system")
        .map(|entry| entry.kind.clone())
        .collect()
}

fn kinds(entries: &[EntryRecord]) -> Vec<String> {
    entries.iter().map(|entry| entry.kind.clone()).collect()
}

async fn entries(conversation: &dyn Conversation) -> Vec<EntryRecord> {
    all_entries(conversation, None).await.unwrap()
}

fn summary(reason: RunSummaryReason, first: EntryId, answer: EntryId, last: EntryId) -> RunSummary {
    RunSummary {
        reason,
        first,
        answer,
        last,
    }
}

/// `pi.live` as JSON; `null` when absent.
async fn live(harness: &dyn Harness, conversation: &dyn Conversation) -> JsonValue {
    crate::harness_inbox::live(harness, conversation.id())
        .await
        .unwrap_or(JsonValue::Null)
}

/// `pi.inbox` as JSON; `null` when absent.
async fn inbox(harness: &dyn Harness, conversation: &dyn Conversation) -> JsonValue {
    harness
        .snapshot(
            &INBOX_DOC.erased(),
            DocArgs::owned(conversation.id()),
            &context(),
        )
        .await
        .unwrap()
        .map_or(JsonValue::Null, |value| json_of(&value.to_value()))
}

/// `inbox.items ?? []` length.
async fn inbox_len(harness: &dyn Harness, conversation: &dyn Conversation) -> usize {
    inbox(harness, conversation).await["items"]
        .as_array()
        .map_or(0, Vec::len)
}

fn task_id(value: &JsonValue) -> TaskId {
    serde_json::from_value(value.clone()).expect("a task ID")
}

/// `harness.getTask(id)`, as JSON.
async fn get_task(harness: &dyn Harness, id: TaskId) -> JsonValue {
    json_of(&harness.get_task(id, &context()).await.unwrap())
}

/// `eventually()` in real time.
#[track_caller]
fn eventually(check: impl FnMut() -> bool + 'static) -> impl Future<Output = ()> {
    wait_for(check, None)
}

/// Whether the future settled once the Harness had 20 ms to decide; it keeps running.
async fn settles<T>(future: Pin<&mut MaybeDone<BoxFuture<'static, T>>>) -> bool {
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    settled(future).await
}

/// Whether the report infos hold one matching `expected`.
fn has_info(setup: &ChatSetup, expected: &JsonValue) -> bool {
    setup.infos.lock().iter().any(|info| {
        let info = json_of(info);
        expected
            .as_object()
            .unwrap()
            .iter()
            .all(|(key, value)| info.get(key) == Some(value))
    })
}

fn infos_of_kind(setup: &ChatSetup, kind: &str) -> Vec<JsonValue> {
    setup
        .infos
        .lock()
        .iter()
        .map(json_of)
        .filter(|info| info["kind"] == kind)
        .collect()
}

fn compaction_settings() -> CompactionSettings {
    CompactionSettings {
        enabled: Some(false),
        reserve_tokens: Some(1000.0),
        keep_recent_tokens: Some(1.0),
        background_tokens: Some(0.0),
        model_overrides: None,
    }
}

/// `hook(CompactionTask, { beforeCompact: async () => ({ kind: "summary", summary: "earlier work" }) })`.
fn summarize_earlier_work() -> pi_durable::harness::types::HookRegistration {
    hook(
        &COMPACTION_TASK,
        CompactionHooks {
            before_compact: Some(Arc::new(|_compaction, _api, _context| {
                async {
                    Ok(Some(CompactDecision::Summary {
                        summary: "earlier work".to_owned(),
                    }))
                }
                .boxed()
            })),
        },
    )
}

/// An `afterRun` hook that records the kinds of the run's history, read through the hook API.
fn reading_history(kinds: Arc<Mutex<Vec<Vec<String>>>>) -> GenerationHooks {
    GenerationHooks {
        after_run: Some(Arc::new(move |run, api, ctx| {
            let kinds = kinds.clone();
            async move {
                let page = api
                    .entries(
                        EntryQuery {
                            conversation_id: api.conversation_id(),
                            min_entry_id: Some(run.first),
                            max_entry_id: Some(run.last),
                            order: Some(ScanOrder::Ascending),
                        },
                        100,
                        None,
                        &ctx,
                    )
                    .await?;
                kinds
                    .lock()
                    .push(page.items.iter().map(|entry| entry.kind.clone()).collect());
                Ok(None)
            }
            .boxed()
        })),
        ..GenerationHooks::default()
    }
}

/// A gated `edit` tool: `started` resolves when it runs, and it returns once `gate` opens.
fn gated_tool(
    name: &str,
    description: &str,
    started: &Deferred,
    gate: &Deferred,
    result: JsonValue,
) -> pi_durable::harness::types::ToolRegistration {
    let (started, gate) = (started.clone(), gate.promise.clone());
    tool(
        name,
        description,
        Arc::new(move |_, _, _| {
            let (started, gate, result) = (started.clone(), gate.clone(), result.clone());
            async move {
                started.resolve(());
                gate.await?;
                Ok(ToolReturn::Result(tool_result(result)))
            }
            .boxed()
        }),
    )
}

fn draft(value: JsonValue) -> pi_durable::harness::types::SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

fn is_busy(error: &AbortReason) -> bool {
    error
        .downcast_ref::<pi_durable::errors::ConversationBusy>()
        .is_some()
}

mod afterrun {
    use super::*;

    // #11141
    #[tokio::test]
    async fn waits_for_the_tasks_an_answer_s_hooks_ask_for_inputs_done_at_the_answer_the_run_busy_until_they_end()
     {
        let setup = setup();
        let state = probe();
        state.set_gate(Some(deferred()));
        install(&setup, &state, None);
        install_extension(&setup, tools());
        setup
            .faux
            .set_responses(vec![call("edit", "a"), done("done")]);
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("go")).await;
        // The input settles with the answer, before the task finishes.
        assert_eq!(wait(&submission).await["status"], "done");
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        let live_state = live(harness.as_ref(), root.as_ref()).await;
        assert_eq!(live_state["run"]["inputs"], json!([]));
        assert_eq!(
            live_state["run"]["afterRun"]["tasks"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        let child = harness
            .get_task(
                task_id(&live_state["run"]["afterRun"]["tasks"][0]),
                &context(),
            )
            .await
            .unwrap()
            .expect("the child");
        let generation_id = task_id(&live_state["run"]["taskId"]);
        assert_eq!(child.owner, Some(generation_id));
        assert!(!child.background);
        let mut idle = pin!(maybe_done(root.wait_for_idle(&context())));
        assert!(!settles(idle.as_mut()).await);

        let all = entries(root.as_ref()).await;
        let answer_id = last_of(&all, "pi.assistant");
        assert_eq!(
            state.asked(),
            [summary(
                RunSummaryReason::Answer,
                first_of(&all, "pi.user"),
                answer_id,
                answer_id
            )]
        );
        state.open_gate();
        idle.as_mut().await;
        idle.as_mut().take_output().unwrap().unwrap();
        let after = live(harness.as_ref(), root.as_ref()).await;
        assert_eq!(after.get("run"), None);
        assert_eq!(after.get("runFailure"), None);
        assert_eq!(
            entries(root.as_ref())
                .await
                .last()
                .map(|entry| entry.kind.clone()),
            Some("test.tests".to_owned())
        );
        let generation = get_task(harness.as_ref(), generation_id).await;
        assert_match_object(
            &generation["state"],
            &json!({
                "status": "terminal",
                "outcome": { "status": "completed", "result": { "entryId": answer_id.0 } },
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn asks_after_a_terminate_round_the_run_s_last_entry_its_newest_result_or_its_handoff_s_reset()
     {
        for (tool_name, last_kind) in [("finish", "pi.tool-result"), ("handoff", "pi.reset")] {
            let setup = setup();
            let state = probe();
            install(&setup, &state, None);
            install_extension(&setup, tools());
            setup.faux.set_responses(vec![call(tool_name, "a")]);
            let (harness, root) = open(&setup).await;
            wait(&submit(root.as_ref(), input("go")).await).await;
            root.wait_for_idle(&context()).await.unwrap();
            let all = entries(root.as_ref()).await;
            assert_eq!(
                state.asked(),
                [summary(
                    RunSummaryReason::Terminate,
                    first_of(&all, "pi.user"),
                    last_of(&all, "pi.assistant"),
                    last_of(&all, last_kind),
                )]
            );
            assert_eq!(state.runs(), ["run 1"]);
            assert_eq!(live(harness.as_ref(), root.as_ref()).await.get("run"), None);
            harness.close(&context()).await.unwrap();
        }
    }

    // #11141
    #[tokio::test]
    async fn ends_the_run_in_one_commit_without_an_afterrun_hook_and_after_the_hook_when_it_asks_for_nothing()
     {
        let plain = setup();
        let state = probe();
        let mut tasks_only = Extension::new("tasks-only");
        tasks_only.tasks = Some(vec![AnyTask::new(tests_task(&state))]);
        install_extension(&plain, tasks_only);
        plain.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&plain).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        // No hook: the answer's commit ended the run.
        assert_eq!(live(harness.as_ref(), root.as_ref()).await, json!({}));
        harness.close(&context()).await.unwrap();

        let setup = setup();
        let asking = state.clone();
        install(
            &setup,
            &state,
            Some(after_run(move |run, _ctx| {
                asking.asked.lock().push(run);
                async { Ok(None) }.boxed()
            })),
        );
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.asked().len(), 1);
        assert!(state.runs().is_empty());
        assert_eq!(live(harness.as_ref(), root.as_ref()).await, json!({}));
        harness.close(&context()).await.unwrap();
    }

    /// An after-run extension whose hook asks for a task only on its first ask.
    fn install_first_only(setup: &ChatSetup, state: &Arc<Probe>) {
        let tests = tests_task(state);
        let (asking, requested) = (state.clone(), tests.clone());
        install_extension(
            setup,
            generation_extension(
                "after-run",
                vec![AnyTask::new(tests)],
                GenerationHooks {
                    after_run: Some(after_run(move |run, _ctx| {
                        let count = {
                            let mut asked = asking.asked.lock();
                            asked.push(run);
                            asked.len()
                        };
                        // Only the first run gets a task.
                        let tasks = (count == 1).then(|| tests_request(&requested, "run 1"));
                        async move {
                            Ok(match tasks {
                                Some(task) => Some(HookTasks { tasks: vec![task?] }),
                                None => None,
                            })
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
    }

    // #11141
    #[tokio::test]
    async fn queues_input_during_the_tasks_and_places_it_after_them_writes_first_then_steers_and_follow_ups()
     {
        let setup = setup();
        let state = probe();
        state.set_gate(Some(deferred()));
        install_first_only(&setup, &state);
        // The task admits its result for the model in its own commit.
        *state.admit.lock() = Some(Arc::new(|handle, tx| {
            async move {
                handle
                    .admit(
                        tx,
                        draft(json!({
                            "type": "write",
                            "entry": {
                                "kind": "test.result",
                                "model": [{ "role": "user", "content": "tests passed", "timestamp": 1 }],
                            },
                        })),
                    )
                    .await?;
                Ok(())
            }
            .boxed()
        }));
        setup
            .faux
            .set_responses(vec![done("first"), done("second"), done("third")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;

        let steer = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "steer", "whenBusy": "steer" }),
        )
        .await;
        let follow_up = submit(root.as_ref(), input("later")).await;
        let rejected = root
            .submit(
                draft(json!({ "type": "input", "content": "x", "whenBusy": "reject" })),
                &context(),
            )
            .await;
        assert!(
            rejected.as_ref().is_err_and(is_busy),
            "{:?}",
            rejected.err()
        );
        let rejected = root
            .submit(draft(json!({ "type": "continue" })), &context())
            .await;
        assert!(
            rejected.as_ref().is_err_and(is_busy),
            "{:?}",
            rejected.err()
        );
        // Busy, so not idle: it queues and starts the next run after the tasks.
        let idle_steer = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "steer 2", "whenBusy": "steer", "whenIdle": "reject" }),
        )
        .await;
        let note = submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "test.note" } }),
        )
        .await;
        assert_eq!(crate::harness_inbox::status(&note).await["status"], "done");
        assert_eq!(
            crate::harness_inbox::status(&steer).await["status"],
            "queued"
        );
        assert_eq!(inbox_len(harness.as_ref(), root.as_ref()).await, 3);

        state.open_gate();
        root.wait_for_idle(&context()).await.unwrap();
        for submission in [&steer, &follow_up, &idle_steer] {
            assert_eq!(wait(submission).await["status"], "done");
        }
        let all = entries(root.as_ref()).await;
        assert_eq!(
            kinds_without_system(&all),
            [
                "pi.user",
                "pi.assistant",
                "test.note",
                "test.tests",
                "test.result",
                "pi.user",
                "pi.user",
                "pi.assistant",
                "pi.user",
                "pi.assistant",
            ]
        );
        assert_eq!(
            user_texts(&all),
            ["go", "tests passed", "steer", "later", "steer 2"]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn places_a_reset_queued_during_the_tasks_after_them() {
        let setup = setup();
        let state = probe();
        state.set_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        root.reset(None, &context()).await.unwrap();
        assert!(kind_of(&entries(root.as_ref()).await, "pi.reset").is_empty());
        state.open_gate();
        root.wait_for_idle(&context()).await.unwrap();
        let all = kinds(&entries(root.as_ref()).await);
        assert_eq!(all[all.len() - 2..], ["test.tests", "pi.reset"]);
        harness.close(&context()).await.unwrap();
    }

    fn again() -> YieldHookResult {
        YieldHookResult::Continue {
            continue_: UserMessageContent::Text("again".to_owned()),
        }
    }

    // #11141
    #[tokio::test]
    async fn asks_once_a_run_really_ends_not_while_onyield_continues_it_and_when_a_queued_steer_drops_the_continuation()
     {
        let setup = setup();
        let state = probe();
        install(&setup, &state, None);
        let yields = Arc::new(AtomicUsize::new(0));
        install_extension(
            &setup,
            generation_extension(
                "again",
                Vec::new(),
                GenerationHooks {
                    on_yield: Some(Arc::new(move |_answer, _api, _ctx| {
                        let count = yields.fetch_add(1, Ordering::SeqCst) + 1;
                        async move { Ok((count <= 2).then(again)) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup
            .faux
            .set_responses(vec![done("1"), done("2"), done("3")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            state.asked(),
            [summary(
                RunSummaryReason::Answer,
                first_of(&all, "pi.user"),
                last_of(&all, "pi.assistant"),
                last_of(&all, "pi.assistant"),
            )]
        );
        harness.close(&context()).await.unwrap();

        // A steer queued while the answer's hooks run: the continuation is dropped, and the run ends after its task.
        let dropped = setup_fresh();
        let second = probe();
        install(&dropped, &second, None);
        let root2: Arc<Mutex<Option<Arc<dyn Conversation>>>> = Arc::default();
        let (asking, steering_root) = (second.clone(), root2.clone());
        install_extension(
            &dropped,
            generation_extension(
                "steering",
                Vec::new(),
                GenerationHooks {
                    on_yield: Some(Arc::new(move |_answer, _api, _ctx| {
                        let (asking, root) = (asking.clone(), steering_root.clone());
                        async move {
                            if !asking.asked().is_empty() {
                                return Ok(None);
                            }
                            let root = root.lock().clone().expect("the root");
                            root.submit(
                                draft(json!({ "type": "input", "content": "steer", "whenBusy": "steer" })),
                                &context(),
                            )
                            .await?;
                            Ok(Some(again()))
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        dropped.faux.set_responses(vec![done("1"), done("2")]);
        let (harness, root) = open(&dropped).await;
        *root2.lock() = Some(root.clone());
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(second.asked().len(), 2);
        assert_eq!(second.runs(), ["run 1", "run 2"]);
        assert_eq!(user_texts(&entries(root.as_ref()).await), ["go", "steer"]);
        harness.close(&context()).await.unwrap();
    }

    fn setup_fresh() -> ChatSetup {
        setup()
    }

    // #11141
    #[tokio::test]
    async fn asks_the_hooks_again_after_a_crash_before_the_tasks_exist_and_never_once_they_do() {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let state = probe();
        state.set_hook_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.asked().len() == 1).await;
        opened.kill(&killed); // a crash while the hook runs, in `finish`
        state.set_hook_gate(None);
        state.set_gate(Some(deferred()));
        let opened = open_killable(&path, &setup).await;
        opened.harness.resume().unwrap();
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        assert_eq!(state.asked().len(), 2);
        opened.kill(&killed); // a crash while the task runs, in `drain`
        state.set_gate(None);
        let opened = open_killable(&path, &setup).await;
        opened.root.wait_for_idle(&context()).await.unwrap();
        // The task ran again; the hook was not asked again, and only one task exists.
        assert_eq!(state.asked().len(), 2);
        assert_eq!(state.runs(), ["run 2", "run 2"]);
        assert_eq!(
            kind_of(&entries(opened.root.as_ref()).await, "test.tests").len(),
            1
        );
        let tasks = opened.harness.inspect(&context()).await.unwrap().tasks;
        assert!(tasks.is_empty(), "{tasks:?}");
        opened.harness.close(&context()).await.unwrap();

        // An orderly close in `drain` resumes the same way.
        let (_closing_directory, closing) = sqlite_path();
        let other = probe();
        other.set_gate(Some(deferred()));
        let setup2 = setup_fresh();
        install(&setup2, &other, None);
        setup2.faux.set_responses(vec![done("done")]);
        let reopened = open_killable(&closing, &setup2).await;
        wait(&submit(reopened.root.as_ref(), input("go")).await).await;
        let watched = other.clone();
        eventually(move || watched.runs().len() == 1).await;
        reopened.harness.close(&context()).await.unwrap();
        other.set_gate(None);
        let reopened = open_killable(&closing, &setup2).await;
        reopened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(other.asked().len(), 1);
        assert_eq!(other.runs(), ["run 1", "run 1"]);
        reopened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn ends_an_answered_run_without_a_failure_when_stop_comes_while_the_hooks_run_or_the_tasks_run()
     {
        for stage in ["finish", "drain"] {
            let setup = setup();
            let state = probe();
            let tests = tests_task(&state);
            state.set_gate(Some(deferred()));
            let (asking, requested) = (state.clone(), tests.clone());
            install_extension(
                &setup,
                generation_extension(
                    "after-run",
                    vec![AnyTask::new(tests)],
                    GenerationHooks {
                        after_run: Some(after_run(move |run, ctx| {
                            asking.asked.lock().push(run);
                            let requested = requested.clone();
                            async move {
                                if stage == "finish" {
                                    aborted::<()>(ctx.abort_signal().unwrap().clone()).await?;
                                }
                                Ok(Some(HookTasks {
                                    tasks: vec![tests_request(&requested, "run 1")?],
                                }))
                            }
                            .boxed()
                        })),
                        ..GenerationHooks::default()
                    },
                ),
            );
            setup.faux.set_responses(vec![done("done")]);
            let (harness, root) = open(&setup).await;
            let submission = submit(root.as_ref(), input("go")).await;
            submission.wait(&context()).await.unwrap();
            let watched = state.clone();
            eventually(move || {
                if stage == "finish" {
                    watched.asked().len() == 1
                } else {
                    watched.runs().len() == 1
                }
            })
            .await;
            root.abort(&context(), None).await.unwrap();
            let live_state = live(harness.as_ref(), root.as_ref()).await;
            assert_eq!(live_state.get("run"), None);
            assert_eq!(live_state.get("runFailure"), None);
            assert_eq!(
                crate::harness_inbox::status(&submission).await["status"],
                "done"
            );
            assert_eq!(state.aborted(), usize::from(stage == "drain"));
            let expected: &[&str] = if stage == "drain" { &["run 1"] } else { &[] };
            assert_eq!(state.runs(), expected);
            harness.close(&context()).await.unwrap();
        }
    }

    // #11141
    #[tokio::test]
    async fn ends_the_run_normally_when_one_of_its_tasks_is_aborted_on_its_own() {
        let setup = setup();
        let state = probe();
        state.set_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        let live_state = live(harness.as_ref(), root.as_ref()).await;
        harness
            .abort_task(
                task_id(&live_state["run"]["afterRun"]["tasks"][0]),
                &context(),
            )
            .await
            .unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.aborted(), 1);
        assert_eq!(live(harness.as_ref(), root.as_ref()).await, json!({}));
        assert_match_object(
            &get_task(harness.as_ref(), task_id(&live_state["run"]["taskId"])).await["state"],
            &json!({ "status": "terminal", "outcome": { "status": "completed" } }),
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn reports_broken_requests_and_hooks_and_creates_the_rest() {
        let setup = setup();
        let state = probe();
        let tests = tests_task(&state);
        let nothing = || -> PhaseHandler<JsonValue, JsonValue, JsonValue, ()> {
            Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed())
        };
        let run_phase = || {
            let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
                IndexMap::new();
            phases.insert("run".to_owned(), nothing());
            phases
        };
        let throwing: JsonTask = define_task(TaskDefinition {
            name: "test.throwing".to_owned(),
            version: 1,
            initial: Arc::new(|_| Err(plain_error("initial failed"))),
            phases: run_phase(),
            abort: nothing(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task");
        // Its `initial()` starts at a phase the definition does not have.
        let bad_start: JsonTask = define_task(TaskDefinition {
            name: "test.bad-start".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "nowhere" }))),
            phases: run_phase(),
            abort: nothing(),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task");
        let unknown: JsonTask = define_task(TaskDefinition {
            name: "test.unknown".to_owned(),
            ..tests_definition(&state)
        })
        .expect("a valid task");
        let requests = vec![
            HookTask {
                task: AnyTask::new(unknown),
                input: JsonValue::Null,
            },
            HookTask {
                task: AnyTask::new((*GENERATION_TASK).clone()),
                input: json!({}),
            },
            hook_task(throwing.clone(), JsonValue::Null).unwrap(),
            hook_task(bad_start.clone(), JsonValue::Null).unwrap(),
            tests_request(&tests, "ok").unwrap(),
        ];
        install_extension(
            &setup,
            generation_extension(
                "after-run",
                vec![
                    AnyTask::new(tests),
                    AnyTask::new(throwing),
                    AnyTask::new(bad_start),
                ],
                GenerationHooks {
                    after_run: Some(after_run(move |_run, _ctx| {
                        let tasks = requests.clone();
                        async move { Ok(Some(HookTasks { tasks })) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        install_extension(
            &setup,
            generation_extension(
                "broken",
                Vec::new(),
                GenerationHooks {
                    after_run: Some(after_run(|_run, _ctx| {
                        async { Err(plain_error("hook failed")) }.boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.runs(), ["ok"]);
        // One report per hook, against the hook's extension; the requests of one hook come together.
        let extensions: Vec<JsonValue> = infos_of_kind(&setup, "extension_error")
            .iter()
            .map(|info| info["extension"].clone())
            .collect();
        assert_eq!(extensions, [json!("after-run"), json!("broken")]);
        let reports = setup.reports.lock().clone();
        let rejected = reports[0]
            .downcast_ref::<HookTaskRequestsRejected>()
            .expect("an aggregate of the rejections");
        assert_eq!(
            rejected.errors.iter().map(message).collect::<Vec<_>>(),
            [
                "Task test.unknown is not installed",
                "A hook cannot start the built-in task pi.generation",
                "initial failed",
                "Task test.bad-start starts at the unknown phase nowhere",
            ]
        );
        assert_eq!(message(&reports[1]), "hook failed");
        assert_eq!(live(harness.as_ref(), root.as_ref()).await, json!({}));
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn creates_a_requested_task_from_the_installed_definition_calling_its_initial_once_off_the_line()
     {
        let setup = setup();
        let installed_calls = Arc::new(AtomicUsize::new(0));
        let token_calls = Arc::new(AtomicUsize::new(0));
        let define = |version: u32, count: Arc<AtomicUsize>| -> JsonTask {
            let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
                IndexMap::new();
            phases.insert(
                "run".to_owned(),
                Arc::new(|_task, runtime, ctx| {
                    async move {
                        runtime
                            .commit(
                                Box::new(|_tx, _current| {
                                    async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                                }),
                                &ctx,
                                None,
                            )
                            .await
                    }
                    .boxed()
                }),
            );
            define_task(TaskDefinition {
                name: "test.versioned".to_owned(),
                version,
                initial: Arc::new(move |_| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({ "phase": "run" }))
                }),
                phases,
                abort: Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
                migrate: None,
                hooks: None,
            })
            .expect("a valid task")
        };
        let installed = define(2, installed_calls.clone());
        // The hook's extension holds an older copy of the task.
        let stale = define(1, token_calls.clone());
        let mut tasks = Extension::new("tasks");
        tasks.tasks = Some(vec![AnyTask::new(installed)]);
        install_extension(&setup, tasks);
        install_extension(
            &setup,
            generation_extension(
                "asker",
                Vec::new(),
                GenerationHooks {
                    after_run: Some(after_run(move |_run, _ctx| {
                        let request = hook_task(stale.clone(), JsonValue::Null);
                        async move {
                            Ok(Some(HookTasks {
                                tasks: vec![request.map_err(AbortReason::error)?],
                            }))
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        let conversation_id = root.id();
        let created = harness_impl(harness.as_ref())
            .expect("a Harness")
            .commit(
                tx_change(move |tx| {
                    async move {
                        tx.scan_tasks(
                            TaskQuery {
                                conversation_id: Some(conversation_id),
                                kind: Some("test.versioned".to_owned()),
                                ..TaskQuery::default()
                            },
                            10,
                            None,
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(created.items.len(), 1);
        assert_match_object(
            &json_of(&created.items[0]),
            &json!({ "version": 2, "state": { "status": "terminal" } }),
        );
        assert_eq!(
            (
                installed_calls.load(Ordering::SeqCst),
                token_calls.load(Ordering::SeqCst)
            ),
            (1, 0)
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn lets_a_hook_read_the_run_s_history_tool_results_included() {
        let setup = setup();
        let kinds: Arc<Mutex<Vec<String>>> = Arc::default();
        let answer_kinds: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        install_extension(&setup, tools());
        let (seen, answers) = (kinds.clone(), answer_kinds.clone());
        install_extension(
            &setup,
            generation_extension(
                "reader",
                Vec::new(),
                GenerationHooks {
                    after_run: Some(Arc::new(move |run, api, ctx| {
                        let (seen, answers) = (seen.clone(), answers.clone());
                        async move {
                            let page = api
                                .entries(
                                    EntryQuery {
                                        conversation_id: api.conversation_id(),
                                        min_entry_id: Some(run.first),
                                        max_entry_id: Some(run.last),
                                        order: Some(ScanOrder::Ascending),
                                    },
                                    100,
                                    None,
                                    &ctx,
                                )
                                .await?;
                            seen.lock()
                                .extend(page.items.iter().map(|entry| entry.kind.clone()));
                            let answer = api.entry(run.answer, &ctx).await?;
                            answers.lock().push(answer.map(|entry| entry.kind));
                            Ok(None)
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup
            .faux
            .set_responses(vec![call("edit", "a"), done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(*answer_kinds.lock(), [Some("pi.assistant".to_owned())]);
        let kinds: Vec<String> = kinds
            .lock()
            .iter()
            .filter(|kind| *kind != "pi.system")
            .cloned()
            .collect();
        assert_eq!(
            kinds,
            ["pi.user", "pi.assistant", "pi.tool-result", "pi.assistant"]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn lets_a_hook_read_the_run_s_history_after_a_compaction_summarized_the_start_of_the_run()
    {
        let setup = setup();
        setup.settings.lock().compaction = Some(compaction_settings());
        let gate = deferred::<()>();
        let started = deferred::<()>();
        let runs: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        let mut slow = Extension::new("slow");
        slow.tools = Some(vec![gated_tool(
            "edit",
            "Edit a file",
            &started,
            &gate,
            json!({ "output": [{ "type": "text", "text": "edited" }] }),
        )]);
        slow.hooks = Some(vec![
            summarize_earlier_work(),
            hook(&GENERATION_TASK, reading_history(runs.clone())),
        ]);
        install_extension(&setup, slow);
        setup
            .faux
            .set_responses(vec![call("edit", "a"), done("done")]);
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("go")).await;
        started.promise.clone().await.unwrap();
        // Its summary is placed at the round's post-tools boundary, in the middle of the run.
        let compaction = root.compact(None, &context()).await.unwrap();
        harness.wait_for_task(compaction, &context()).await.unwrap();
        gate.resolve(());
        submission.wait(&context()).await.unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        let active: Vec<String> = root
            .context(&context(), None)
            .await
            .unwrap()
            .entries
            .iter()
            .map(|entry| entry.kind.clone())
            .collect();
        // The active context lost the run's input to the summary; the run's history did not.
        assert!(!active.contains(&"pi.user".to_owned()), "{active:?}");
        let runs = runs.lock().clone();
        assert_eq!(runs.len(), 1);
        let history: Vec<&String> = runs[0].iter().filter(|kind| *kind != "pi.system").collect();
        assert_eq!(
            history,
            [
                "pi.user",
                "pi.assistant",
                "pi.tool-result",
                "pi.compaction",
                "pi.assistant",
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn ends_an_answered_run_completed_without_a_failure_once_finish_was_cut_off_restartlimit_times()
     {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        setup.settings.lock().restart_limit = Some(1.0);
        let state = probe();
        state.set_hook_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.asked().len() == 1).await;
        submit(opened.root.as_ref(), input("later")).await;
        opened.kill(&killed);
        let opened = open_killable(&path, &setup).await;
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.asked().len(), 1);
        let live_state = live(opened.harness.as_ref(), opened.root.as_ref()).await;
        assert_eq!(live_state.get("run"), None);
        assert_eq!(live_state.get("runFailure"), None);
        // Queued items stay, as after a failed run.
        assert_eq!(
            inbox_len(opened.harness.as_ref(), opened.root.as_ref()).await,
            1
        );
        assert!(
            has_info(
                &setup,
                &json!({ "kind": "task_interrupted", "reason": "restart_limit" })
            ),
            "{:?}",
            setup.infos.lock()
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn keeps_the_run_busy_while_an_after_run_task_cannot_run_until_stop_orphans_it() {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let state = probe();
        state.set_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        opened.kill(&killed);
        // Reopened without the extension: its task is blocked.
        let bare = setup_fresh();
        let opened = open_killable(&path, &bare).await;
        opened.harness.resume().unwrap();
        let live_state = live(opened.harness.as_ref(), opened.root.as_ref()).await;
        assert_eq!(
            live_state["run"]["afterRun"]["tasks"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        let inspecting = opened.harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = inspecting.clone();
                async move {
                    harness
                        .inspect(&context())
                        .await
                        .unwrap()
                        .tasks
                        .iter()
                        .any(|task| matches!(task.state, TaskInspectionState::Blocked { .. }))
                }
                .boxed()
            },
            None,
        )
        .await;
        let mut idle = pin!(maybe_done(opened.root.wait_for_idle(&context())));
        assert!(!settles(idle.as_mut()).await);
        opened.root.abort(&context(), None).await.unwrap();
        let after = live(opened.harness.as_ref(), opened.root.as_ref()).await;
        assert_eq!(after.get("run"), None);
        assert_eq!(after.get("runFailure"), None);
        assert_match_object(
            &get_task(
                opened.harness.as_ref(),
                task_id(&live_state["run"]["afterRun"]["tasks"][0]),
            )
            .await["state"],
            &json!({ "status": "terminal", "outcome": { "status": "orphaned" } }),
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn starts_a_fix_run_with_a_follow_up_a_task_admits_after_the_tasks() {
        let setup = setup();
        let state = probe();
        install_first_only(&setup, &state);
        *state.admit.lock() = Some(Arc::new(|handle, tx| {
            async move {
                handle
                    .admit(
                        tx,
                        draft(json!({
                            "type": "input",
                            "content": "fix the tests",
                            "requestId": "fix-1",
                            "whenBusy": "followUp",
                        })),
                    )
                    .await?;
                Ok(())
            }
            .boxed()
        }));
        setup.faux.set_responses(vec![done("done"), done("fixed")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            kinds_without_system(&all),
            [
                "pi.user",
                "pi.assistant",
                "test.tests",
                "pi.user",
                "pi.assistant"
            ]
        );
        assert_eq!(user_texts(&all), ["go", "fix the tests"]);
        let asked = state.asked();
        assert_eq!(asked.len(), 2);
        // The fix run's history starts with its own input.
        assert_eq!(asked[1].first, kind_of(&all, "pi.user")[1].id);
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn gives_a_continue_after_a_failed_run_the_failed_run_s_history() {
        let setup = setup();
        let state = probe();
        install(&setup, &state, None);
        install_extension(&setup, tools());
        setup
            .faux
            .set_responses(vec![call("edit", "a"), done("done")]);
        let (harness, root) = open(&setup).await;
        root.configure(
            AgentChange {
                max_turns: Some(Some(1.0)),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
        let failed = wait(&submit(root.as_ref(), input("go")).await).await;
        assert_eq!(failed["status"], "unanswered");
        let user = first_of(&entries(root.as_ref()).await, "pi.user");
        assert_match_object(
            &live(harness.as_ref(), root.as_ref()).await["runFailure"],
            &json!({ "reason": "turn_limit", "first": user.0 }),
        );
        assert!(state.asked().is_empty());
        let admitting = root.clone();
        harness_impl(harness.as_ref())
            .expect("a Harness")
            .commit(
                tx_change(move |tx| {
                    async move {
                        admitting
                            .admit(tx, draft(json!({ "type": "continue" })))
                            .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        let answer_id = last_of(&entries(root.as_ref()).await, "pi.assistant");
        assert_eq!(
            state.asked(),
            [summary(
                RunSummaryReason::Answer,
                user,
                answer_id,
                answer_id
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn ends_the_run_without_asking_when_the_hooks_are_deselected_before_finish_runs() {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let state = probe();
        state.set_hook_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.asked().len() == 1).await;
        opened.kill(&killed);
        setup
            .registry
            .uninstall(&define_extension(Extension::new("after-run")));
        let opened = open_killable(&path, &setup).await;
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.asked().len(), 1);
        assert!(state.runs().is_empty());
        assert_eq!(
            live(opened.harness.as_ref(), opened.root.as_ref()).await,
            json!({})
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn starts_a_fork_of_a_conversation_running_its_after_run_tasks_idle() {
        let setup = setup();
        let state = probe();
        state.set_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        submit(root.as_ref(), input("later")).await;
        let answer_id = last_of(&entries(root.as_ref()).await, "pi.assistant");
        let fork = root
            .fork(
                answer_id,
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(live(harness.as_ref(), fork.as_ref()).await.get("run"), None);
        assert_eq!(inbox_len(harness.as_ref(), fork.as_ref()).await, 0);
        state.open_gate();
        root.wait_for_idle(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn gives_a_run_without_a_recorded_first_entry_its_answer_as_first() {
        let setup = setup();
        let state = probe();
        install(&setup, &state, None);
        let root_cell: Arc<Mutex<Option<Arc<dyn Conversation>>>> = Arc::default();
        let legacy_root = root_cell.clone();
        install_extension(
            &setup,
            generation_extension(
                "legacy",
                Vec::new(),
                GenerationHooks {
                    // As a run started before `first` existed.
                    on_yield: Some(Arc::new(move |_answer, _api, _ctx| {
                        let root = legacy_root.lock().clone().expect("the root");
                        async move {
                            let id = root.id();
                            root.commit(
                                Box::new(move |tx| {
                                    async move {
                                        let live = tx
                                            .doc(&LIVE_DOC.erased(), DocArgs::owned(id), None)
                                            .await?;
                                        live.at("run")
                                            .and_then(|run| run.delete("first"))
                                            .map_err(AbortReason::error)?;
                                        Ok(Box::new(()) as pi_durable::harness::types::CommitValue)
                                    }
                                    .boxed()
                                }),
                                &context(),
                                None,
                            )
                            .await?;
                            Ok(None)
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(vec![done("done")]);
        let (harness, root) = open(&setup).await;
        *root_cell.lock() = Some(root.clone());
        wait(&submit(root.as_ref(), input("go")).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        let answer_id = last_of(&entries(root.as_ref()).await, "pi.assistant");
        assert_eq!(
            state.asked(),
            [summary(
                RunSummaryReason::Answer,
                answer_id,
                answer_id,
                answer_id
            )]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn ends_the_run_normally_when_its_after_run_task_is_cut_off_restartlimit_times() {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        setup.settings.lock().restart_limit = Some(1.0);
        let state = probe();
        state.set_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.runs().len() == 1).await;
        let generation =
            task_id(&live(opened.harness.as_ref(), opened.root.as_ref()).await["run"]["taskId"]);
        // The task is cut off, and the waiting generation is not: the scheduler faults the task, and the run ends.
        opened.kill(&killed);
        state.set_gate(None);
        let opened = open_killable(&path, &setup).await;
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_match_object(
            &get_task(opened.harness.as_ref(), generation).await["state"],
            &json!({ "status": "terminal", "outcome": { "status": "completed" } }),
        );
        assert_eq!(
            live(opened.harness.as_ref(), opened.root.as_ref())
                .await
                .get("runFailure"),
            None
        );
        assert_eq!(state.runs(), ["run 1"]);
        assert!(
            has_info(
                &setup,
                &json!({ "kind": "task_faulted", "reason": "restart_limit" })
            ),
            "{:?}",
            setup.infos.lock()
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn reports_no_task_interrupted_for_a_task_that_ends_normally_after_the_limit_was_lowered()
    {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let started = Arc::new(AtomicUsize::new(0));
        let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
            IndexMap::new();
        let (count, settings) = (started.clone(), setup.settings.clone());
        phases.insert(
            "run".to_owned(),
            Arc::new(move |_task, runtime, ctx| {
                let (count, settings) = (count.clone(), settings.clone());
                async move {
                    if count.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
                        // The run a crash cuts off.
                        futures::future::pending::<()>().await;
                    }
                    // The host lowers the limit while the rerun runs.
                    settings.lock().restart_limit = Some(1.0);
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        let worker: JsonTask = define_task(TaskDefinition {
            name: "test.worker".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
            phases,
            abort: Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
            migrate: None,
            hooks: None,
        })
        .expect("a valid task");
        let mut extension = Extension::new("worker");
        extension.tasks = Some(vec![AnyTask::new(worker.clone())]);
        install_extension(&setup, extension);
        let opened = open_killable(&path, &setup).await;
        let value = opened
            .root
            .commit(
                Box::new(move |tx| {
                    async move {
                        let id = tx
                            .create_task(
                                &worker,
                                JsonValue::Null,
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await?;
                        Ok(Box::new(id) as pi_durable::harness::types::CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let id = pi_durable::harness::types::downcast_commit::<TaskId>(value).unwrap();
        opened.harness.resume().unwrap();
        let watched = started.clone();
        eventually(move || watched.load(Ordering::SeqCst) == 1).await;
        opened.kill(&killed);
        let opened = open_killable(&path, &setup).await;
        let settled = json_of(&opened.harness.wait_for_task(id, &context()).await.unwrap());
        assert_eq!(settled["state"]["outcome"]["status"], "completed");
        assert_eq!(
            infos_of_kind(&setup, "task_interrupted"),
            Vec::<JsonValue>::new()
        );
        setup.settings.lock().restart_limit = None;
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn reports_no_task_interrupted_for_a_generation_that_ends_normally_after_the_limit_was_lowered_in_finish()
     {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = setup();
        let state = probe();
        state.set_hook_gate(Some(deferred()));
        install(&setup, &state, None);
        setup.faux.set_responses(vec![done("done")]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.asked().len() == 1).await;
        opened.kill(&killed); // `finish` cut off once
        let rerun = deferred::<()>();
        state.set_hook_gate(Some(rerun.clone()));
        let opened = open_killable(&path, &setup).await;
        opened.harness.resume().unwrap();
        let watched = state.clone();
        eventually(move || watched.asked().len() == 2).await;
        // The host lowers the limit while the hook runs; the phase had started under the old one and ends normally.
        setup.settings.lock().restart_limit = Some(1.0);
        rerun.resolve(());
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.runs(), ["run 2"]);
        assert_eq!(
            infos_of_kind(&setup, "task_interrupted"),
            Vec::<JsonValue>::new()
        );
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }

    // #11141
    #[tokio::test]
    async fn asks_after_a_terminate_round_at_the_turn_limit_terminate_wins() {
        let setup = setup();
        let state = probe();
        install(&setup, &state, None);
        install_extension(&setup, tools());
        setup.faux.set_responses(vec![call("finish", "a")]);
        let (harness, root) = open(&setup).await;
        root.configure(
            AgentChange {
                max_turns: Some(Some(1.0)),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
        assert_eq!(
            wait(&submit(root.as_ref(), input("go")).await).await["status"],
            "done"
        );
        root.wait_for_idle(&context()).await.unwrap();
        let asked = state.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].reason, RunSummaryReason::Terminate);
        assert_eq!(state.runs(), ["run 1"]);
        assert_eq!(
            live(harness.as_ref(), root.as_ref())
                .await
                .get("runFailure"),
            None
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn starts_a_continue_s_history_at_its_first_tool_round_when_nothing_failed_and_nothing_was_placed()
     {
        let setup = setup();
        let kinds: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        install_extension(&setup, tools());
        install_extension(
            &setup,
            generation_extension("reader", Vec::new(), reading_history(kinds.clone())),
        );
        setup
            .faux
            .set_responses(vec![call("edit", "a"), done("done")]);
        let (harness, root) = open(&setup).await;
        // A host writes the user message itself, then continues.
        submit(
            root.as_ref(),
            json!({
                "type": "write",
                "entry": { "kind": "app.prompt", "model": [{ "role": "user", "content": "go", "timestamp": 1 }] },
            }),
        )
        .await;
        wait(&submit(root.as_ref(), json!({ "type": "continue" })).await).await;
        root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(
            *kinds.lock(),
            [["pi.assistant", "pi.tool-result", "pi.assistant"]]
        );
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn leaves_a_summary_queued_during_the_tasks_stale_behind_a_terminate_round_s_handoff() {
        let setup = setup();
        setup.settings.lock().compaction = Some(compaction_settings());
        let state = probe();
        install(&setup, &state, None);
        let gate = deferred::<()>();
        let started = deferred::<()>();
        let mut slow = Extension::new("slow-handoff");
        slow.tools = Some(vec![gated_tool(
            "handoff",
            "End the run in a new context",
            &started,
            &gate,
            handed_off(),
        )]);
        slow.hooks = Some(vec![summarize_earlier_work()]);
        install_extension(&setup, slow);
        setup.faux.set_responses(vec![call("handoff", "a")]);
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("go")).await;
        started.promise.clone().await.unwrap();
        let compaction = root.compact(None, &context()).await.unwrap();
        harness.wait_for_task(compaction, &context()).await.unwrap();
        gate.resolve(());
        submission.wait(&context()).await.unwrap();
        root.wait_for_idle(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        // The handoff's reset landed with the answer; the summary, cutting before it, settled stale at the run's end.
        assert!(kind_of(&all, "pi.compaction").is_empty());
        let all_kinds = kinds(&all);
        assert_eq!(all_kinds[all_kinds.len() - 2..], ["pi.reset", "test.tests"]);
        let asked = state.asked();
        assert_eq!(asked[0].reason, RunSummaryReason::Terminate);
        assert_eq!(asked[0].last, first_of(&all, "pi.reset"));
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn stores_the_answer_s_held_progress_with_commit_a_and_asks_again_after_an_orderly_close_in_finish()
     {
        let killed = Killed::default();
        let (_directory, path) = sqlite_path();
        let setup = streaming_setup(200.0);
        setup.settings.lock().progress = Some(PartialProgressPolicy {
            partial_interval_ms: None,
            output_interval_ms: None,
            persist_within_ms: Some(f64::INFINITY),
        });
        let state = probe();
        let tests = tests_task(&state);
        let hook_gate: Arc<Mutex<Option<Deferred>>> = Arc::new(Mutex::new(Some(deferred())));
        let (asking, requested, gate) = (state.clone(), tests.clone(), hook_gate.clone());
        install_extension(
            &setup,
            generation_extension(
                "after-run",
                vec![AnyTask::new(tests)],
                GenerationHooks {
                    after_run: Some(after_run(move |run, ctx| {
                        asking.asked.lock().push(run);
                        let (requested, gate) = (requested.clone(), gate.lock().clone());
                        async move {
                            if let Some(gate) = gate {
                                tokio::select! {
                                    settled = gate.promise.clone() => settled?,
                                    rejected = aborted::<()>(ctx.abort_signal().unwrap().clone()) => rejected?,
                                }
                            }
                            Ok(Some(HookTasks {
                                tasks: vec![tests_request(&requested, "run")?],
                            }))
                        }
                        .boxed()
                    })),
                    ..GenerationHooks::default()
                },
            ),
        );
        setup.faux.set_responses(vec![done(&"x".repeat(40))]);
        let opened = open_killable(&path, &setup).await;
        wait(&submit(opened.root.as_ref(), input("go")).await).await;
        let watched = state.clone();
        eventually(move || watched.asked().len() == 1).await;
        opened.kill(&killed);
        let opened = open_killable(&path, &setup).await;
        let stored = live(opened.harness.as_ref(), opened.root.as_ref()).await;
        assert_eq!(stored.get("generation"), None);
        assert_eq!(stored["run"]["afterRun"], json!({}));
        let assistant = kind_of(&entries(opened.root.as_ref()).await, "pi.assistant");
        assert_eq!(
            text_of(assistant[0].model.as_ref().and_then(|model| model.first())),
            Some("x".repeat(40))
        );
        opened.harness.resume().unwrap();
        let watched = state.clone();
        eventually(move || watched.asked().len() == 2).await;
        opened.harness.close(&context()).await.unwrap();
        *hook_gate.lock() = None;
        let opened = open_killable(&path, &setup).await;
        opened.root.wait_for_idle(&context()).await.unwrap();
        assert_eq!(state.asked().len(), 3);
        assert_eq!(state.runs(), ["run"]);
        opened.harness.close(&context()).await.unwrap();
        killed.close().await;
    }
}

mod endrun {
    use super::*;

    /// Run `end_run` on a draft of `live` in a commit of a fresh Session, and return the draft's value.
    async fn ended(live: JsonValue, ends: Vec<(u64, RunEnd)>) -> JsonValue {
        let session = create_session(Arc::new(MemoryStorage::new()), None);
        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let tracker = track(Json::from(live));
                        let change = tracker.begin_change();
                        let draft = change.state().map_err(AbortReason::error)?;
                        for (task, end) in ends {
                            end_run(tx, &draft, TaskId(task), end)?;
                        }
                        Ok(draft.value().map_err(AbortReason::error)?.to_value())
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap()
    }

    fn unanswered(reason: RunFailureReason) -> RunEnd {
        RunEnd::Unanswered {
            reason,
            detail: None,
            settlement: None,
        }
    }

    // #11141
    #[tokio::test]
    async fn leaves_a_run_it_does_not_own_alone_and_ends_an_answered_run_without_a_failure() {
        let live = json!({ "run": { "taskId": 1, "inputs": [], "turns": 0, "afterRun": { "tasks": [5] } } });
        let after = ended(
            live.clone(),
            vec![(2, unanswered(RunFailureReason::Faulted))],
        )
        .await;
        assert_eq!(json_of(&after["run"]["afterRun"]), json!({ "tasks": [5] }));
        let after = ended(
            live,
            vec![
                (2, unanswered(RunFailureReason::Faulted)),
                (1, unanswered(RunFailureReason::Aborted)),
            ],
        )
        .await;
        assert_eq!(after.get("run"), None);
        assert_eq!(after.get("runFailure"), None);
    }

    // #11141
    #[tokio::test]
    async fn copies_a_failed_run_s_first_entry_into_runfailure() {
        let live = json!({ "run": { "taskId": 1, "inputs": [], "turns": 0, "first": 7 } });
        let after = ended(live, vec![(1, unanswered(RunFailureReason::ModelError))]).await;
        assert_match_object(
            &json_of(&after["runFailure"]),
            &json!({ "reason": "model_error", "first": 7 }),
        );
    }
}
