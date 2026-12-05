//! Port of packages/durable/test/harness-telemetry.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Spans and metrics are compared as their JSON, with numbers written as JavaScript writes them ([`js_of`]), so
//!   `toMatchObject` and `toContainEqual` compare JSON values.
//! - `vi.spyOn(storage, "submission")` is `ControlledStorage::submission_read_count`. `vi.spyOn(telemetry.propagation,
//!   ...)` is [`Spied`], which the recorder hands out as the propagation of itself, its spans, the parents it extracts
//!   and the root `extract` falls back to (`InMemoryTelemetryContext::set_propagation`), so it sees every call.
//! - `setup.now` throwing is [`Clock::fail`]: the Harness clock of [`open_tracked`] returns its error while it is set.
//! - Rust errors have no `name`, so the faulted case throws a plain error whose message is the diagnostic, and the
//!   check that the exception name stays out of the span looks for a text the error does not carry.
//! - A commit listener's throw is an `Err` from `advance`, and the promise it returns is the `ObserverWork` it returns.
//! - `toBe` on an error is [`AbortReason::ptr_eq`].
//! - Calls upstream starts without awaiting are spawned on the test's runtime, so they run on as a promise does.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use chord::context::{Context, with_telemetry};
use chord::json::JsonValue;
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxModelDefinition, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{AssistantMessage, StopReason, TextContent, TextOrImageContent};
use pi_codemode::{CodemodeSandbox, CodemodeSandboxBaseOptions, CodemodeSandboxOptions};
use pi_durable::codemode::codemode::{CodemodeToolOptions, create_codemode_tool};
use pi_durable::harness::compaction::COMPACTION_TASK;
use pi_durable::harness::define::define_tool;
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::types::{
    AgentChange, AnyTask, CommitValue, CompactDecision, CompactionHooks, CompactionSettings,
    Conversation, GenerationHooks, Harness, HarnessModels, HarnessOptions, HarnessSettingsSource,
    ModelRef, QueueMode, RootOptions, SubmissionDraft, ToolExecute, ToolExecutionApi,
    ToolExecutionResult, ToolRegistration, ToolReplay, ToolReturn, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitChange, CommitObservation, CommitObserver, CommitPublication, ConversationOwnership,
    EntryDraft, HostCallback, NextTaskState, ObserverAdvance, PhaseHandler, ReportFrom, ReportInfo,
    Session, SessionEnd, Storage, SubmissionCreate, SubmissionStatus, TableCommitChange, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRuntime, TaskTrace, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{obj, str};
use pi_telemetry::metrics::{
    HistogramOptions, InstrumentOptions, TelemetryCounter, TelemetryHistogram, TelemetryMetrics,
    TelemetryUpDownCounter,
};
use pi_telemetry::{
    InMemoryTelemetryContext, NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, SpanAttributes,
    SpanCallback, SpanLink, SpanOptions, SpanStatus, TelemetryCarrier, TelemetryContext,
    TelemetryContextExt, TelemetryPropagation, TelemetrySpan,
};
use serde_json::json;

use crate::chat_support::{ChatSetup, chat_setup, wait_for};
use crate::harness_support::{add_hooks, add_task, add_tool};
use crate::session_support::{
    ControlledStorage, Gate, assert_match_object, context, flush, on_value, plain_error,
};
use crate::task_support::{OpenTasksOptions, aborted, deferred, open_tasks};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Runtime = Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// `value` with its numbers as JavaScript writes them, so `2000.0` equals `2000`.
fn js_of<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::from_str(&pi_js::stringify(&serde_json::to_value(value).unwrap())).unwrap()
}

/// `JSON.stringify(value)`.
fn stringify<T: serde::Serialize>(value: &T) -> String {
    pi_js::stringify(&serde_json::to_value(value).unwrap())
}

/// `expect(list).toContainEqual(item)`.
#[track_caller]
fn assert_contains(list: &[JsonValue], item: &JsonValue) {
    assert!(
        list.contains(item),
        "expected {} to contain {item}",
        JsonValue::Array(list.to_vec())
    );
}

/// The Harness clock's failure: while set, the clock throws it.
#[derive(Clone, Default)]
struct Clock(Arc<Mutex<Option<AbortReason>>>);

impl Clock {
    fn fail(&self, error: Option<AbortReason>) {
        *self.0.lock() = error;
    }
}

/// What [`open_tracked`] opened.
struct Tracked {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
}

async fn open_tracked(
    storage: Arc<dyn Storage>,
    setup: &ChatSetup,
    telemetry: Arc<dyn TelemetryContext>,
) -> Tracked {
    open_tracked_with(storage, setup, telemetry, Clock::default()).await
}

async fn open_tracked_with(
    storage: Arc<dyn Storage>,
    setup: &ChatSetup,
    telemetry: Arc<dyn TelemetryContext>,
    clock: Clock,
) -> Tracked {
    let settings = setup.settings.clone();
    let now = setup.now.clone();
    let reports = setup.reports.clone();
    let infos = setup.infos.clone();
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: Some(telemetry),
            models: HarnessModels::Models(setup.models.clone()),
            identity: None,
            registry: setup.registry.clone(),
            settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                Some(settings.lock().clone())
            }))),
            env: None,
            conversation_created: None,
            now: Some(Arc::new(move || {
                if let Some(error) = clock.0.lock().clone() {
                    return Err(error);
                }
                let now = now.lock().clone();
                Ok(now())
            })),
            set_timer: None,
            on_wake: None,
            on_report: Some(Arc::new(move |report| {
                reports.lock().push(report.error);
                infos.lock().push(report.info);
                Ok(())
            })),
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
                agent: Some(AgentChange {
                    model: Some(Some(ModelRef::new("faux", "faux-1"))),
                    ..AgentChange::default()
                }),
                init: None,
            }),
        )
        .await
        .unwrap();
    Tracked { harness, root }
}

fn tool_reply(name: &str, args: JsonValue) -> FauxResponseStep {
    let JsonValue::Object(args) = args else {
        panic!("call arguments are an object");
    };
    faux_assistant_message(
        faux_tool_call(
            name,
            args,
            FauxToolCallOptions {
                id: Some("call-1".to_owned()),
            },
        ),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
    .into()
}

fn answer_message(text: &str) -> AssistantMessage {
    faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default())
}

fn answer(text: &str) -> FauxResponseStep {
    answer_message(text).into()
}

/// A faux step that resolves `reached` and answers `text` once `gate` resolves.
fn gated_answer(
    reached: &crate::task_support::Deferred<()>,
    gate: &crate::task_support::Deferred<()>,
    text: &'static str,
) -> FauxResponseStep {
    let reached = reached.clone();
    let gate = gate.promise.clone();
    FauxResponseStep::async_factory(move |_context, _options, _state, _model| {
        reached.resolve(());
        let gate = gate.clone();
        async move {
            let _ = gate.await;
            Ok(answer_message(text))
        }
    })
}

fn input(content: &str) -> SubmissionDraft {
    draft(json!({ "type": "input", "content": content }))
}

fn draft(value: JsonValue) -> SubmissionDraft {
    serde_json::from_value(value).expect("a submission draft")
}

/// A tool's `execute` from an async closure.
fn execute<F, Fut>(f: F) -> ToolExecute
where
    F: Fn(JsonValue, Arc<dyn ToolExecutionApi>, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<ToolReturn, AbortReason>> + Send + 'static,
{
    Arc::new(move |args, api, call_context| f(args, api, call_context).boxed())
}

fn tool(name: &str, parameters: JsonValue, execute: ToolExecute) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters,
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
    })
}

fn no_parameters() -> JsonValue {
    obj(Vec::<(String, pi_schema::builders::Property)>::new()).into_value()
}

/// `{ output: [{ type: "text", text }] }`.
fn text_output(text: &str) -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(text.to_owned()))].into()),
        ..ToolExecutionResult::default()
    }))
}

/// `{ output: [] }`.
fn empty_output() -> Result<ToolReturn, AbortReason> {
    Ok(ToolReturn::Result(ToolExecutionResult {
        output: Some(Vec::new().into()),
        ..ToolExecutionResult::default()
    }))
}

fn handler<F, Fut>(f: F) -> Handler
where
    F: Fn(pi_durable::types::TaskRecord, Runtime, Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |task, runtime, phase_context| f(task, runtime, phase_context).boxed())
}

/// `runtime.commit(() => next, ctx)`.
fn commit_next(
    runtime: &Runtime,
    commit_context: &Context,
    next: JsonValue,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    let next: NextTaskState = serde_json::from_value(next).expect("a next task state");
    runtime.commit(
        Box::new(move |_tx, _current| async move { Ok(Some(next)) }.boxed()),
        commit_context,
        None,
    )
}

fn completed_null() -> JsonValue {
    json!({ "status": "terminal", "outcome": { "status": "completed", "result": null } })
}

fn aborted_state() -> JsonValue {
    json!({ "status": "terminal", "outcome": { "status": "aborted" } })
}

fn define(
    name: &str,
    initial: JsonValue,
    phases: Vec<(&str, Handler)>,
    abort: Handler,
) -> JsonTask {
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(move |_| Ok(initial.clone())),
        phases: phases
            .into_iter()
            .map(|(name, handler)| (name.to_owned(), handler))
            .collect::<IndexMap<_, _>>(),
        abort,
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// The abort handler most tasks here use: `{ status: "terminal", outcome: { status: "aborted" } }`.
fn abort_plain() -> Handler {
    handler(|_task, runtime, ctx| commit_next(&runtime, &ctx, aborted_state()))
}

/// A phase that completes the task with `null`.
fn finish() -> Handler {
    handler(|_task, runtime, ctx| commit_next(&runtime, &ctx, completed_null()))
}

fn install(setup: &ChatSetup, task: &JsonTask) {
    add_task(&setup.registry, AnyTask::new(task.clone()), None);
}

/// `conversation.commit(f, ctx)`, its value taken back as `T`.
async fn commit_in<T: Send + 'static>(
    conversation: &dyn Conversation,
    commit_context: &Context,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            commit_context,
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// `root.commit((tx) => tx.createTask(task, null, options), ctx)`.
async fn create_task(
    conversation: &dyn Conversation,
    commit_context: &Context,
    task: &JsonTask,
    trace: Option<TaskTrace>,
) -> TaskId {
    let task = task.clone();
    commit_in(conversation, commit_context, move |tx| {
        async move {
            let mut options = TaskOptions::new(TaskOwnership::Conversation);
            options.trace = trace;
            tx.create_task(&task, JsonValue::Null, options).await
        }
        .boxed()
    })
    .await
    .unwrap()
}

/// `harness.commit(change, context)`.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

/// `harness.commit((tx) => tx.scanTasks({ kind }, 10))`, as JSON.
async fn scan_tasks(harness: &dyn Harness, kind: &str) -> Vec<JsonValue> {
    let kind = kind.to_owned();
    let page = harness_commit(harness, move |tx| {
        async move {
            tx.scan_tasks(
                TaskQuery {
                    kind: Some(kind),
                    ..TaskQuery::default()
                },
                10,
                None,
            )
            .await
        }
        .boxed()
    })
    .await
    .unwrap();
    page.items.iter().map(js_of).collect()
}

/// `telemetry.getSpans()`, as JSON.
fn spans(telemetry: &InMemoryTelemetryContext) -> Vec<JsonValue> {
    telemetry.get_spans().iter().map(js_of).collect()
}

/// `telemetry.getMetrics()`, as JSON.
fn metrics(telemetry: &InMemoryTelemetryContext) -> Vec<JsonValue> {
    telemetry.get_metrics().iter().map(js_of).collect()
}

fn named(spans: &[JsonValue], name: &str) -> Vec<JsonValue> {
    spans
        .iter()
        .filter(|span| span["name"] == name)
        .cloned()
        .collect()
}

fn metrics_named(telemetry: &InMemoryTelemetryContext, name: &str) -> Vec<JsonValue> {
    metrics(telemetry)
        .into_iter()
        .filter(|metric| metric["name"] == name)
        .collect()
}

/// The attributes of every `pi.durable.reports` measurement.
fn report_counts(telemetry: &InMemoryTelemetryContext) -> Vec<JsonValue> {
    metrics_named(telemetry, "pi.durable.reports")
        .into_iter()
        .map(|metric| metric["attributes"].clone())
        .collect()
}

fn all_settled(telemetry: &InMemoryTelemetryContext) -> bool {
    telemetry.get_spans().iter().all(|span| span.settled)
}

async fn wait_settled(telemetry: &InMemoryTelemetryContext) {
    wait_for(|| all_settled(telemetry), None).await;
}

/// `telemetry.startSpan({ name }, callback)` for a callback that does not fail.
async fn in_span<T, F, Fut>(telemetry: &InMemoryTelemetryContext, name: &str, callback: F) -> T
where
    T: Send,
    F: FnOnce(Arc<dyn TelemetrySpan>) -> Fut + Send,
    Fut: std::future::Future<Output = T> + Send,
{
    telemetry
        .start_span(SpanOptions::new(name), |span| async move {
            Ok::<_, Infallible>(callback(span).await)
        })
        .await
        .unwrap_or_else(|never| match never {})
}

fn link(context: &JsonValue) -> JsonValue {
    json!([{ "context": context, "attributes": {} }])
}

/// A host listener of `observeCommits()` from its `advance`.
struct Advance<F>(F);

impl<F: Fn(&CommitPublication) -> ObserverAdvance + Send + Sync> CommitObserver for Advance<F> {
    fn advance(&self, publication: &CommitPublication, _context: &Context) -> ObserverAdvance {
        (self.0)(publication)
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

fn observe(
    harness: &dyn Harness,
    advance: impl Fn(&CommitPublication) -> ObserverAdvance + Send + Sync + 'static,
) -> CommitObservation {
    harness.observe_commits(Arc::new(Advance(advance)))
}

/// Whether `publication` appends a `pi.user` entry.
fn appends_user(publication: &CommitPublication) -> bool {
    publication.changes.iter().any(|change| {
        matches!(change, CommitChange::Table(TableCommitChange::Entry { value }) if value.kind == "pi.user")
    })
}

/// The in-memory recorder's propagation spied on: upstream's `vi.spyOn(telemetry.propagation, ...)`. The recorder
/// hands it out as the propagation of itself, its spans, the parents it extracts and the root `extract` falls back to,
/// as upstream's recorder is the propagation of all of them, so it sees every call.
struct Spied {
    recorder: Arc<InMemoryTelemetryContext>,
    /// `inject` calls whose target was the recorder.
    root_injects: AtomicUsize,
    /// `extract` calls without a carrier.
    empty_extracts: AtomicUsize,
}

impl Spied {
    fn install(recorder: &Arc<InMemoryTelemetryContext>) -> Arc<Self> {
        let spied = Arc::new(Self {
            recorder: recorder.clone(),
            root_injects: AtomicUsize::new(0),
            empty_extracts: AtomicUsize::new(0),
        });
        recorder.set_propagation(Some(spied.clone()));
        spied
    }

    /// `mockRestore()`.
    fn restore(&self) {
        self.recorder.set_propagation(None);
    }
}

impl TelemetryPropagation for Spied {
    fn inject(&self, target: &dyn TelemetryContext) -> Option<TelemetryCarrier> {
        let address = target as *const dyn TelemetryContext as *const ();
        if std::ptr::eq(address, Arc::as_ptr(&self.recorder) as *const ()) {
            self.root_injects.fetch_add(1, Ordering::SeqCst);
        }
        TelemetryPropagation::inject(self.recorder.as_ref(), target)
    }

    fn extract(&self, carrier: Option<&TelemetryCarrier>) -> Arc<dyn TelemetryContext> {
        if carrier.is_none() {
            self.empty_extracts.fetch_add(1, Ordering::SeqCst);
        }
        TelemetryPropagation::extract(self.recorder.as_ref(), carrier)
    }
}

/// Metrics whose instruments throw `metrics down`: upstream's `{ ...NOOP_TELEMETRY_METRICS, <instrument>: () =>
/// throwingMetric }` for the instruments set here.
struct ThrowingMetrics {
    counter: bool,
    up_down_counter: bool,
}

struct Throwing;

impl TelemetryCounter for Throwing {
    fn add(&self, _value: f64, _attributes: Option<&SpanAttributes>) -> Result<(), AbortReason> {
        Err(plain_error("metrics down"))
    }
}

impl TelemetryUpDownCounter for Throwing {
    fn add(&self, _value: f64, _attributes: Option<&SpanAttributes>) -> Result<(), AbortReason> {
        Err(plain_error("metrics down"))
    }
}

impl TelemetryMetrics for ThrowingMetrics {
    fn counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryCounter> {
        if self.counter {
            Arc::new(Throwing)
        } else {
            NOOP_TELEMETRY_METRICS.counter(name, options)
        }
    }

    fn up_down_counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryUpDownCounter> {
        if self.up_down_counter {
            Arc::new(Throwing)
        } else {
            NOOP_TELEMETRY_METRICS.up_down_counter(name, options)
        }
    }

    fn histogram(
        &self,
        name: &str,
        options: Option<&HistogramOptions>,
    ) -> Arc<dyn TelemetryHistogram> {
        NOOP_TELEMETRY_METRICS.histogram(name, options)
    }
}

/// `{ ...NOOP_TELEMETRY_CONTEXT, metrics }`, optionally with an `addEvent` that throws `telemetry down`.
struct Noop {
    metrics: Option<Arc<dyn TelemetryMetrics>>,
    failing_events: bool,
}

impl TelemetryContext for Noop {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        self.metrics
            .clone()
            .or_else(|| NOOP_TELEMETRY_CONTEXT.metrics())
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        NOOP_TELEMETRY_CONTEXT.propagation()
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        let noop: &'static Arc<dyn TelemetrySpan> = &NOOP_TELEMETRY_CONTEXT;
        noop.start_span_dyn(options, callback)
    }
}

impl TelemetrySpan for Noop {
    fn add_link(&self, _link: &SpanLink) {}

    fn add_event(
        &self,
        _name: &str,
        _attributes: Option<&SpanAttributes>,
    ) -> Result<(), AbortReason> {
        if self.failing_events {
            return Err(plain_error("telemetry down"));
        }
        Ok(())
    }

    fn set_attributes(&self, _attributes: &SpanAttributes) {}

    fn set_status(&self, _status: &SpanStatus) {}
}

mod durable_telemetry {
    use super::*;

    #[tokio::test]
    async fn records_content_free_submit_and_phase_spans_nested_parents_checkpoints_entry_events_and_metrics()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        add_tool(
            &setup.registry,
            tool(
                "inner",
                obj([("secret", str().into())]).into_value(),
                execute(|_args, _api, _ctx| async { text_output("private-result") }),
            ),
            None,
        );
        add_tool(
            &setup.registry,
            tool(
                "outer",
                no_parameters(),
                execute(|_args, api, ctx| async move {
                    api.execute_tool("inner", json!({ "secret": "private-argument" }), &ctx, None)
                        .await?;
                    text_output("private-output")
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            tool_reply("outer", json!({})),
            answer("private-answer"),
        ]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let submitted = root
            .submit(
                draft(
                    json!({ "type": "input", "content": "private-input", "requestId": "dedupe" }),
                ),
                &context(),
            )
            .await
            .unwrap();
        submitted.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        let record = js_of(&submitted.status(&context()).await.unwrap());
        let again = root
            .submit(
                draft(json!({
                    "type": "input",
                    "content": "another-private-input",
                    "requestId": "dedupe",
                })),
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(js_of(&again.status(&context()).await.unwrap()), record);
        let spans = spans(&telemetry);
        let submit = named(&spans, "pi.durable.submit")[0].clone();
        assert_match_object(
            &submit,
            &json!({
                "parentId": null,
                "attributes": { "submission.id": js_of(&submitted.id()), "result": "placed" },
            }),
        );
        assert_eq!(record["trace"], submit["context"]);
        let phases = named(&spans, "pi.durable.phase");
        assert!(phases.len() > 4);
        let requests = named(&spans, "pi.ai.request");
        assert_eq!(requests.len(), 2);
        for request in &requests {
            let parent = phases
                .iter()
                .find(|phase| phase["id"] == request["parentId"])
                .expect("the request's parent phase");
            assert_eq!(parent["attributes"]["phase"], "request");
        }
        assert_match_object(
            &phases[0],
            &json!({
                "parentContext": submit["context"],
                "attributes": { "phase": "prepare", "resumed": false, "outcome": "next=request" },
            }),
        );
        let outer = phases
            .iter()
            .find(|span| span["attributes"]["tool.name"] == "outer")
            .unwrap();
        let inner = phases
            .iter()
            .find(|span| span["attributes"]["tool.name"] == "inner")
            .unwrap();
        assert_eq!(inner["parentContext"], outer["context"]);
        assert_match_object(
            &outer["attributes"],
            &json!({ "phase": "call", "outcome": "done", "tool.call_id": "call-1" }),
        );
        assert_contains(
            outer["events"].as_array().unwrap(),
            &json!({ "name": "pi.durable.checkpoint", "attributes": { "phase": "execute" } }),
        );
        assert!(
            phases
                .iter()
                .any(|span| span["attributes"]["outcome"] == "waiting")
        );
        assert_contains(
            submit["events"].as_array().unwrap(),
            &json!({
                "name": "pi.durable.entry",
                "attributes": { "entry.id": record["entry"], "entry.kind": "pi.user" },
            }),
        );
        let phase_events: Vec<JsonValue> = phases
            .iter()
            .flat_map(|span| span["events"].as_array().unwrap().clone())
            .collect();
        assert_contains(
            &phase_events,
            &json!({
                "name": "pi.durable.submission",
                "attributes": {
                    "submission.id": js_of(&submitted.id()),
                    "status": "done",
                    "answer.entry_id": record["answer"],
                },
            }),
        );
        let recorded = stringify(
            &spans
                .iter()
                .map(|span| json!({ "attributes": span["attributes"], "events": span["events"] }))
                .collect::<Vec<_>>(),
        );
        for content in [
            "private-input",
            "private-answer",
            "private-output",
            "private-result",
            "private-argument",
            "secret",
            "gen_ai",
        ] {
            assert!(!recorded.contains(content), "{content} in {recorded}");
        }
        harness.close(&context()).await.unwrap();
        let metrics = metrics(&telemetry);
        assert_eq!(
            metrics
                .iter()
                .filter(|metric| metric["name"] == "pi.durable.phase.duration")
                .count(),
            phases.len()
        );
        assert_eq!(
            metrics
                .iter()
                .filter(|metric| metric["name"] == "pi.durable.tasks.active")
                .map(|metric| metric["value"].as_f64().unwrap())
                .sum::<f64>(),
            0.0
        );
        for metric in metrics
            .iter()
            .filter(|metric| metric["name"].as_str().unwrap().starts_with("pi.durable."))
        {
            assert!(
                !metric["attributes"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .any(|key| key.contains("id")),
                "{metric}"
            );
        }
        assert!(setup.reports.lock().is_empty());
    }

    #[tokio::test]
    async fn returns_admission_results_without_re_reading_records_or_probing_root_link_targets() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        setup.faux.set_responses(vec![
            gated_answer(&reached, &gate, "first"),
            answer("second"),
        ]);
        let Tracked { harness, root } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        let reads = storage.submission_read_count.load(Ordering::SeqCst);
        let spied = Spied::install(&telemetry);
        let ctx = context();
        let first = root.submit(input("first"), &ctx).await.unwrap();
        let _ = reached.promise.clone().await;
        let second = root
            .submit(
                draft(json!({ "type": "input", "content": "second", "requestId": "queued" })),
                &ctx,
            )
            .await
            .unwrap();
        let duplicate = root
            .submit(
                draft(json!({ "type": "input", "content": "ignored", "requestId": "queued" })),
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(duplicate.id(), second.id());
        assert_eq!(storage.submission_read_count.load(Ordering::SeqCst), reads);
        assert_eq!(spied.root_injects.load(Ordering::SeqCst), 0);
        assert_eq!(spied.empty_extracts.load(Ordering::SeqCst), 0);
        assert_eq!(
            named(&spans(&telemetry), "pi.durable.submit")
                .iter()
                .map(|span| span["attributes"]["result"].clone())
                .collect::<Vec<_>>(),
            [json!("placed"), json!("queued"), json!("queued")]
        );
        spied.restore();
        gate.resolve(());
        first.wait(&context()).await.unwrap();
        second.wait(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn inherits_omitted_or_undefined_task_traces_and_stores_no_carrier_for_an_explicit_root()
    {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let task = define(
            "test.trace",
            json!({ "phase": "finish" }),
            vec![("finish", finish())],
            abort_plain(),
        );
        install(&setup, &task);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let ids = in_span(&telemetry, "creator", |span| {
            let root = root.clone();
            let task = task.clone();
            async move {
                commit_in(
                    root.as_ref(),
                    &with_telemetry(span, &context()),
                    move |tx| {
                        async move {
                            let options = |trace| {
                                let mut options = TaskOptions::new(TaskOwnership::Conversation);
                                options.trace = trace;
                                options
                            };
                            Ok(vec![
                                tx.create_task(&task, JsonValue::Null, options(None))
                                    .await?,
                                tx.create_task(&task, JsonValue::Null, options(None))
                                    .await?,
                                tx.create_task(
                                    &task,
                                    JsonValue::Null,
                                    options(Some(TaskTrace::Root)),
                                )
                                .await?,
                            ])
                        }
                        .boxed()
                    },
                )
                .await
                .unwrap()
            }
        })
        .await;
        for id in &ids {
            harness.wait_for_task(*id, &context()).await.unwrap();
        }
        wait_settled(&telemetry).await;
        let creator = spans(&telemetry)[0].clone();
        let mut traces = Vec::new();
        for id in &ids {
            let record = harness.get_task(*id, &context()).await.unwrap().unwrap();
            traces.push(js_of(&record).get("trace").cloned());
        }
        assert_eq!(
            traces,
            [
                Some(creator["context"].clone()),
                Some(creator["context"].clone()),
                None
            ]
        );
        let phases = named(&spans(&telemetry), "pi.durable.phase");
        assert_eq!(
            phases
                .iter()
                .map(|span| span["parentContext"].clone())
                .collect::<Vec<_>>(),
            [
                creator["context"].clone(),
                creator["context"].clone(),
                JsonValue::Null
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_checkpoints_only_when_the_running_phase_changes() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let task = define(
            "test.checkpoint",
            json!({ "phase": "call", "count": 0 }),
            vec![
                (
                    "call",
                    handler(|_task, runtime, ctx| async move {
                        for checkpoint in [
                            json!({ "phase": "call", "count": 1 }),
                            json!({ "phase": "call", "count": 2 }),
                            json!({ "phase": "finish", "count": 2 }),
                        ] {
                            commit_next(
                                &runtime,
                                &ctx,
                                json!({ "status": "running", "checkpoint": checkpoint }),
                            )
                            .await?;
                        }
                        Ok(())
                    }),
                ),
                ("finish", finish()),
            ],
            abort_plain(),
        );
        install(&setup, &task);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let id = create_task(root.as_ref(), &context(), &task, None).await;
        harness.wait_for_task(id, &context()).await.unwrap();
        wait_settled(&telemetry).await;
        let checkpoints: Vec<JsonValue> = spans(&telemetry)
            .iter()
            .flat_map(|span| span["events"].as_array().unwrap().clone())
            .filter(|event| event["name"] == "pi.durable.checkpoint")
            .collect();
        assert_eq!(
            checkpoints,
            [json!({ "name": "pi.durable.checkpoint", "attributes": { "phase": "finish" } })]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn starts_each_queued_input_s_run_in_its_admission_trace_and_links_input_roots_to_their_caller()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        setup.faux.set_responses(vec![
            gated_answer(&reached, &gate, "first"),
            answer("second"),
        ]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        in_span(&telemetry, "caller", |caller| {
            let root = root.clone();
            async move {
                let ctx = with_telemetry(caller, &context());
                let first = root.submit(input("first"), &ctx).await.unwrap();
                let _ = reached.promise.clone().await;
                let second = root.submit(input("second"), &ctx).await.unwrap();
                assert_eq!(
                    second.status(&ctx).await.unwrap().status,
                    SubmissionStatus::Queued
                );
                gate.resolve(());
                first.wait(&ctx).await.unwrap();
                second.wait(&ctx).await.unwrap();
            }
        })
        .await;
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        let spans = spans(&telemetry);
        let caller = named(&spans, "caller")[0].clone();
        let submits = named(&spans, "pi.durable.submit");
        assert_eq!(submits.len(), 2);
        for submit in &submits {
            assert_eq!(submit["parentId"], JsonValue::Null);
            assert_eq!(submit["links"], link(&caller["context"]));
            assert!(spans.iter().any(|span| {
                span["name"] == "pi.durable.phase"
                    && span["attributes"]["phase"] == "prepare"
                    && stringify(&span["parentContext"]) == stringify(&submit["context"])
            }));
        }
        assert_ne!(submits[0]["context"], submits[1]["context"]);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn links_the_other_queued_inputs_to_the_first_invocation_of_their_shared_run() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.settings.lock().follow_up_mode = Some(QueueMode::All);
        let telemetry = InMemoryTelemetryContext::new();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        setup.faux.set_responses(vec![
            gated_answer(&reached, &gate, "first"),
            answer("shared"),
        ]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let first = root.submit(input("first"), &context()).await.unwrap();
        let _ = reached.promise.clone().await;
        let second = root.submit(input("second"), &context()).await.unwrap();
        let third = root.submit(input("third"), &context()).await.unwrap();
        let second_trace = js_of(&second.status(&context()).await.unwrap())["trace"].clone();
        let third_trace = js_of(&third.status(&context()).await.unwrap())["trace"].clone();
        gate.resolve(());
        first.wait(&context()).await.unwrap();
        second.wait(&context()).await.unwrap();
        third.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        let tasks = scan_tasks(harness.as_ref(), "pi.generation").await;
        assert_match_object(
            &tasks[1],
            &json!({ "trace": second_trace, "links": [third_trace] }),
        );
        let phases: Vec<JsonValue> = named(&spans(&telemetry), "pi.durable.phase")
            .into_iter()
            .filter(|span| span["attributes"]["task.id"] == tasks[1]["id"])
            .collect();
        assert_eq!(
            phases
                .iter()
                .map(|span| span["attributes"]["phase"].clone())
                .collect::<Vec<_>>(),
            [json!("prepare"), json!("request")]
        );
        for phase in &phases {
            assert_eq!(phase["links"], link(&third_trace));
        }
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn links_a_steer_admission_to_the_current_run_without_moving_its_work_into_the_steer_s_trace()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let gate = deferred::<()>();
        let reached = deferred::<()>();
        {
            let (gate, reached) = (gate.clone(), reached.clone());
            add_tool(
                &setup.registry,
                tool(
                    "hold",
                    no_parameters(),
                    execute(move |_args, _api, _ctx| {
                        reached.resolve(());
                        let gate = gate.promise.clone();
                        async move {
                            let _ = gate.await;
                            empty_output()
                        }
                    }),
                ),
                None,
            );
        }
        setup
            .faux
            .set_responses(vec![tool_reply("hold", json!({})), answer("answer")]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let first = root.submit(input("first"), &context()).await.unwrap();
        let _ = reached.promise.clone().await;
        let run = harness
            .inspect(&context())
            .await
            .unwrap()
            .tasks
            .into_iter()
            .find(|task| task.record.kind == "pi.generation")
            .unwrap()
            .record;
        let steer = root
            .submit(
                draft(json!({ "type": "input", "content": "steer", "whenBusy": "steer" })),
                &context(),
            )
            .await
            .unwrap();
        let steer_trace = js_of(&steer.status(&context()).await.unwrap())["trace"].clone();
        let steer_span = spans(&telemetry)
            .into_iter()
            .find(|span| span["attributes"]["submission.id"] == js_of(&steer.id()))
            .unwrap();
        assert_match_object(
            &steer_span,
            &json!({ "parentId": null, "links": link(&js_of(&run)["trace"]) }),
        );
        gate.resolve(());
        first.wait(&context()).await.unwrap();
        steer.wait(&context()).await.unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        assert!(
            !named(&spans(&telemetry), "pi.durable.phase")
                .iter()
                .any(|span| stringify(&span["parentContext"]) == stringify(&steer_trace))
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_public_write_admission_open_through_commit_as_a_child_of_its_caller() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let Tracked { harness, root } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        in_span(&telemetry, "caller", |caller| {
            let (root, storage, telemetry) = (root.clone(), storage.clone(), telemetry.clone());
            async move {
                let held = storage.hold_commits();
                let writing = tokio::spawn(root.submit(
                    draft(json!({
                        "type": "write",
                        "entry": { "kind": "app.note", "data": "private-note" },
                    })),
                    &with_telemetry(caller, &context()),
                ));
                held.entered().await;
                let in_flight = named(&spans(&telemetry), "pi.durable.submit")[0].clone();
                assert_match_object(&in_flight, &json!({ "settled": false, "events": [] }));
                held.release();
                let submission = writing.await.unwrap().unwrap();
                let record = js_of(&submission.status(&context()).await.unwrap());
                let all = spans(&telemetry);
                let span = named(&all, "pi.durable.submit")[0].clone();
                assert_match_object(
                    &span,
                    &json!({
                        "parentContext": all[0]["context"],
                        "settled": true,
                        "attributes": { "result": "done" },
                    }),
                );
                assert_eq!(record["trace"], span["context"]);
                assert_eq!(
                    span["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|event| event["name"].clone())
                        .collect::<Vec<_>>(),
                    [json!("pi.durable.entry"), json!("pi.durable.submission")]
                );
            }
        })
        .await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn links_an_input_submitted_inside_a_turn_to_the_calling_phase_without_parenting_it() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        add_tool(
            &setup.registry,
            tool(
                "delegate",
                no_parameters(),
                execute(|_args, api, ctx| async move {
                    let task_id = api.task_id();
                    let child = api
                        .commit(
                            Box::new(move |tx| {
                                async move {
                                    Ok(Box::new(
                                        tx.create_conversation(ConversationOwnership::Task {
                                            task_id,
                                        })
                                        .await?,
                                    ) as CommitValue)
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await?;
                    let child = downcast_commit::<pi_durable::types::ConversationRecord>(child)
                        .expect("the created conversation");
                    let conversation = api.conversation(child.id, &ctx).await?.unwrap();
                    conversation
                        .submit(input("child"), &ctx)
                        .await?
                        .wait(&ctx)
                        .await?;
                    empty_output()
                }),
            ),
            None,
        );
        setup.faux.set_responses(vec![
            tool_reply("delegate", json!({})),
            answer("child answer"),
            answer("parent answer"),
        ]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        root.submit(input("parent"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        let spans = spans(&telemetry);
        let tool = spans
            .iter()
            .find(|span| span["attributes"]["tool.name"] == "delegate")
            .unwrap();
        let child = named(&spans, "pi.durable.submit")[1].clone();
        assert_eq!(child["parentId"], JsonValue::Null);
        assert_eq!(child["links"], link(&tool["context"]));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn parents_background_compaction_to_the_prepare_phase_that_creates_it() {
        let setup = chat_setup(RegisterFauxProviderOptions {
            models: Some(vec![FauxModelDefinition {
                context_window: Some(1000.0),
                max_tokens: Some(100.0),
                ..FauxModelDefinition::new("faux-1")
            }]),
            ..RegisterFauxProviderOptions::default()
        });
        setup.settings.lock().compaction = Some(
            CompactionSettings {
                enabled: Some(true),
                reserve_tokens: Some(300.0),
                keep_recent_tokens: Some(150.0),
                background_tokens: Some(1000.0),
                model_overrides: None,
                ..Default::default()
            }
            .into(),
        );
        let telemetry = InMemoryTelemetryContext::new();
        add_hooks(
            &setup.registry,
            &COMPACTION_TASK,
            CompactionHooks {
                before_compact: Some(Arc::new(|_compaction, _api, _ctx| {
                    async { Ok(Some(CompactDecision::Decline)) }.boxed()
                })),
            },
            None,
        );
        setup.faux.set_responses(vec![answer("done")]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let id = root.id();
        commit_in(root.as_ref(), &context(), move |tx| {
            async move {
                tx.append_entry(
                    id,
                    serde_json::from_value(json!({
                        "kind": "pi.user",
                        "model": [{ "role": "user", "content": "x".repeat(400), "timestamp": 1 }],
                    }))
                    .unwrap(),
                )
                .await?;
                tx.append_entry(
                    id,
                    EntryDraft {
                        model: Some(vec![answer_message(&"y".repeat(400)).into()]),
                        ..EntryDraft::new("pi.assistant")
                    },
                )
                .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        root.submit(input(&"z".repeat(400)), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_for(
            || {
                telemetry.get_spans().iter().any(|span| {
                    span.settled
                        && span.attributes.get("task.name")
                            == Some(&pi_telemetry::AttributeValue::from("pi.compaction"))
                })
            },
            None,
        )
        .await;
        let spans = spans(&telemetry);
        let prepare = spans
            .iter()
            .find(|span| {
                span["attributes"]["task.name"] == "pi.generation"
                    && span["attributes"]["phase"] == "prepare"
            })
            .unwrap();
        let compaction = spans
            .iter()
            .find(|span| span["attributes"]["task.name"] == "pi.compaction")
            .unwrap();
        assert_eq!(compaction["parentContext"], prepare["context"]);
        let tasks = scan_tasks(harness.as_ref(), "pi.compaction").await;
        assert_match_object(
            &tasks[0],
            &json!({ "background": true, "trace": prepare["context"] }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn marks_only_the_first_invocation_after_reopen_resumed_retaining_its_stored_parent() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let recover = Arc::new(AtomicBool::new(false));
        let reached = deferred::<()>();
        let hold = {
            let (recover, reached) = (recover.clone(), reached.clone());
            handler(move |_task, runtime, ctx| {
                let (recover, reached) = (recover.clone(), reached.clone());
                async move {
                    if !recover.load(Ordering::SeqCst) {
                        reached.resolve(());
                        aborted::<()>(ctx.abort_signal().expect("a signal").clone()).await?;
                    }
                    commit_next(
                        &runtime,
                        &ctx,
                        json!({ "status": "running", "checkpoint": { "phase": "finish" } }),
                    )
                    .await
                }
            })
        };
        let task = define(
            "test.resume",
            json!({ "phase": "hold" }),
            vec![("hold", hold), ("finish", finish())],
            abort_plain(),
        );
        install(&setup, &task);
        let Tracked { harness, root } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        let id = in_span(&telemetry, "creator", |span| {
            let (root, task) = (root.clone(), task.clone());
            async move {
                create_task(
                    root.as_ref(),
                    &with_telemetry(span, &context()),
                    &task,
                    None,
                )
                .await
            }
        })
        .await;
        harness.resume().unwrap();
        let _ = reached.promise.clone().await;
        let before = js_of(&harness.get_task(id, &context()).await.unwrap().unwrap());
        harness.close(&context()).await.unwrap();
        recover.store(true, Ordering::SeqCst);
        let reopened_telemetry = InMemoryTelemetryContext::new();
        storage.reopen();
        let Tracked { harness, .. } =
            open_tracked(storage.clone(), &setup, reopened_telemetry.clone()).await;
        harness.wait_for_task(id, &context()).await.unwrap();
        wait_settled(&reopened_telemetry).await;
        let mut all = spans(&telemetry);
        all.extend(spans(&reopened_telemetry));
        let phases = named(&all, "pi.durable.phase");
        assert_eq!(
            phases
                .iter()
                .map(|span| span["attributes"]["resumed"].clone())
                .collect::<Vec<_>>(),
            [json!(false), json!(true), json!(false)]
        );
        assert_eq!(phases[0]["attributes"]["outcome"], "aborted");
        assert_eq!(phases[0]["status"], json!({ "status": "ok" }));
        for phase in &phases {
            assert_eq!(phase["parentContext"], before["trace"]);
        }
        harness.close(&context()).await.unwrap();
        let mut active = metrics_named(&telemetry, "pi.durable.tasks.active");
        active.extend(metrics_named(
            &reopened_telemetry,
            "pi.durable.tasks.active",
        ));
        assert_eq!(
            active
                .iter()
                .map(|metric| metric["value"].clone())
                .collect::<Vec<_>>(),
            [json!(1), json!(-1), json!(1), json!(-1)]
        );
    }

    #[tokio::test]
    async fn emits_entry_and_settlement_events_only_after_successful_storage_commits() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let Tracked { harness, root } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        in_span(&telemetry, "caller", |span| {
            let (root, storage, telemetry) = (root.clone(), storage.clone(), telemetry.clone());
            async move {
                let ctx = with_telemetry(span, &context());
                let id = root.id();
                let rolled_back = commit_in(root.as_ref(), &ctx, move |tx| {
                    async move {
                        tx.append_entry(
                            id,
                            EntryDraft {
                                data: Some(json!("private-rolled-back")),
                                ..EntryDraft::new("app.rolled-back")
                            },
                        )
                        .await?;
                        Err::<(), _>(plain_error("rollback"))
                    }
                    .boxed()
                })
                .await;
                crate::session_support::assert_throws(rolled_back, "rollback");
                assert_eq!(spans(&telemetry)[0]["events"], json!([]));
                let held = storage.hold_commits();
                let writing = {
                    let (root, ctx) = (root.clone(), ctx.clone());
                    tokio::spawn(async move {
                        commit_in(root.as_ref(), &ctx, move |tx| {
                            async move {
                                tx.append_entry(
                                    id,
                                    EntryDraft {
                                        data: Some(json!("private-content")),
                                        ..EntryDraft::new("app.note")
                                    },
                                )
                                .await
                            }
                            .boxed()
                        })
                        .await
                    })
                };
                held.entered().await;
                assert_eq!(spans(&telemetry)[0]["events"], json!([]));
                held.release();
                let entry = writing.await.unwrap().unwrap();
                let entry_id = entry.id;
                let submission = commit_in(root.as_ref(), &ctx, move |tx| {
                    async move {
                        tx.create_submission(
                            serde_json::from_value::<SubmissionCreate>(json!({
                                "conversationId": id,
                                "type": "write",
                                "status": "done",
                                "entry": entry_id,
                            }))
                            .unwrap(),
                        )
                        .await
                    }
                    .boxed()
                })
                .await
                .unwrap();
                assert_eq!(
                    spans(&telemetry)[0]["events"],
                    json!([
                        {
                            "name": "pi.durable.entry",
                            "attributes": { "entry.id": js_of(&entry.id), "entry.kind": "app.note" },
                        },
                        {
                            "name": "pi.durable.submission",
                            "attributes": { "submission.id": js_of(&submission.id), "status": "done" },
                        },
                    ])
                );
            }
        })
        .await;
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_internal_compaction_admissions_as_phase_events_without_a_submit_span() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.settings.lock().compaction = Some(
            CompactionSettings {
                enabled: None,
                reserve_tokens: None,
                keep_recent_tokens: Some(1.0),
                background_tokens: None,
                model_overrides: None,
                ..Default::default()
            }
            .into(),
        );
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let held: Arc<Mutex<Option<Arc<Gate>>>> = Arc::default();
        {
            let (held, storage) = (held.clone(), storage.clone());
            add_hooks(
                &setup.registry,
                &COMPACTION_TASK,
                CompactionHooks {
                    before_compact: Some(Arc::new(move |_compaction, _api, _ctx| {
                        *held.lock() = Some(Arc::new(storage.hold_commits()));
                        async {
                            Ok(Some(CompactDecision::Summary {
                                summary: "private-summary".to_owned(),
                            }))
                        }
                        .boxed()
                    })),
                },
                None,
            );
        }
        let Tracked { harness, root } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        let root_id = root.id();
        commit_in(root.as_ref(), &context(), move |tx| {
            async move {
                tx.append_entry(
                    root_id,
                    serde_json::from_value(json!({
                        "kind": "pi.user",
                        "model": [{ "role": "user", "content": "old", "timestamp": 1 }],
                    }))
                    .unwrap(),
                )
                .await?;
                tx.append_entry(
                    root_id,
                    EntryDraft {
                        model: Some(vec![answer_message("answer").into()]),
                        ..EntryDraft::new("pi.assistant")
                    },
                )
                .await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let id = root.compact(None, &context()).await.unwrap();
        wait_for(|| held.lock().is_some(), None).await;
        let gate = held.lock().clone().unwrap();
        gate.entered().await;
        assert!(named(&spans(&telemetry), "pi.durable.submit").is_empty());
        assert_match_object(
            spans(&telemetry)
                .iter()
                .find(|span| span["attributes"]["task.name"] == "pi.compaction")
                .unwrap(),
            &json!({ "settled": false, "events": [] }),
        );
        gate.release();
        harness.wait_for_task(id, &context()).await.unwrap();
        wait_settled(&telemetry).await;
        let spans = spans(&telemetry);
        let phase = spans
            .iter()
            .find(|span| span["attributes"]["task.name"] == "pi.compaction")
            .unwrap();
        assert!(named(&spans, "pi.durable.submit").is_empty());
        let events = phase["events"].as_array().unwrap();
        assert!(
            events
                .iter()
                .any(|event| event["name"] == "pi.durable.entry")
        );
        assert!(events.iter().any(|event| {
            event["name"] == "pi.durable.submission" && event["attributes"]["status"] == "done"
        }));
        assert!(!stringify(&spans).contains("private-summary"));
        harness.close(&context()).await.unwrap();
    }

    /// `it.each(["faulted", "failed", "orphaned"])("records a fixed %s category and a bounded diagnostic")`.
    async fn records_a_fixed_category_and_a_bounded_diagnostic(status: &'static str) {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let message = "diagnostic ".repeat(80);
        let fail = {
            let message = message.clone();
            handler(move |_task, runtime, ctx| {
                let message = message.clone();
                async move {
                    if status == "faulted" {
                        return Err(plain_error(&message));
                    }
                    let outcome = if status == "orphaned" {
                        json!({ "status": status, "reason": message })
                    } else {
                        json!({
                            "status": status,
                            "error": { "message": message, "detail": "private-error-detail" },
                        })
                    };
                    commit_next(
                        &runtime,
                        &ctx,
                        json!({ "status": "terminal", "outcome": outcome }),
                    )
                    .await
                }
            })
        };
        let task = define(
            "test.fault",
            json!({ "phase": "fail" }),
            vec![("fail", fail)],
            abort_plain(),
        );
        install(&setup, &task);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let id = create_task(
            root.as_ref(),
            &context(),
            &task,
            Some(TaskTrace::Carrier(TelemetryCarrier::from([(
                "unknown".to_owned(),
                "carrier".to_owned(),
            )]))),
        )
        .await;
        let record = js_of(&harness.wait_for_task(id, &context()).await.unwrap());
        assert_match_object(
            &record["state"]["outcome"],
            &if status == "orphaned" {
                json!({ "status": status, "reason": message })
            } else {
                json!({ "status": status, "error": { "message": message } })
            },
        );
        wait_settled(&telemetry).await;
        let span = named(&spans(&telemetry), "pi.durable.phase")[0].clone();
        assert_match_object(
            &span,
            &json!({ "parentId": null, "attributes": { "outcome": "faulted" } }),
        );
        assert_eq!(
            span["status"],
            json!({
                "status": "error",
                "error": { "name": format!("task_{status}"), "message": &message[..500] },
            })
        );
        if status == "faulted" {
            assert_contains(
                span["events"].as_array().unwrap(),
                &json!({
                    "name": "pi.durable.report",
                    "attributes": {
                        "type": "task_faulted",
                        "reason": "threw",
                        "extension": "task:test.fault",
                        "task.id": js_of(&id),
                    },
                }),
            );
        }
        assert!(!stringify(&span).contains("private-exception-name"));
        assert!(!stringify(&span).contains("private-error-detail"));
        assert!(
            !stringify(&json!({ "attributes": span["attributes"], "events": span["events"] }))
                .contains("diagnostic")
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_a_fixed_faulted_category_and_a_bounded_diagnostic() {
        records_a_fixed_category_and_a_bounded_diagnostic("faulted").await;
    }

    #[tokio::test]
    async fn records_a_fixed_failed_category_and_a_bounded_diagnostic() {
        records_a_fixed_category_and_a_bounded_diagnostic("failed").await;
    }

    #[tokio::test]
    async fn records_a_fixed_orphaned_category_and_a_bounded_diagnostic() {
        records_a_fixed_category_and_a_bounded_diagnostic("orphaned").await;
    }

    #[tokio::test]
    async fn keeps_both_interrupted_runs_and_explicit_abort_handlers_at_status_ok() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let reached = deferred::<()>();
        let hold = {
            let reached = reached.clone();
            handler(move |_task, _runtime, ctx| {
                let reached = reached.clone();
                async move {
                    reached.resolve(());
                    aborted::<()>(ctx.abort_signal().expect("a signal").clone()).await
                }
            })
        };
        let task = define(
            "test.abort",
            json!({ "phase": "hold" }),
            vec![("hold", hold)],
            handler(|_task, runtime, ctx| {
                commit_next(
                    &runtime,
                    &ctx,
                    json!({
                        "status": "terminal",
                        "outcome": { "status": "aborted", "reason": "private-abort-reason" },
                    }),
                )
            }),
        );
        install(&setup, &task);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let id = create_task(root.as_ref(), &context(), &task, None).await;
        harness.resume().unwrap();
        let _ = reached.promise.clone().await;
        harness.abort_task(id, &context()).await.unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        wait_settled(&telemetry).await;
        let phases = named(&spans(&telemetry), "pi.durable.phase");
        assert_eq!(
            phases
                .iter()
                .map(|span| span["attributes"]["kind"].clone())
                .collect::<Vec<_>>(),
            [json!("run"), json!("abort")]
        );
        for span in &phases {
            assert_eq!(span["attributes"]["outcome"], "aborted");
            assert_eq!(span["status"], json!({ "status": "ok" }));
        }
        assert!(!stringify(&phases).contains("private-abort-reason"));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn mirrors_runtime_reports_as_fixed_field_phase_events_and_type_only_counters() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let error = plain_error("private-report-payload");
        let report = {
            let error = error.clone();
            handler(move |_task, runtime, ctx| {
                let error = error.clone();
                async move {
                    runtime.report(error.clone(), None)?;
                    runtime.report(
                        error.clone(),
                        Some(ReportFrom::Extension {
                            extension: Some("reporting-extension".to_owned()),
                        }),
                    )?;
                    runtime.report(
                        error,
                        Some(ReportFrom::Host {
                            callback: HostCallback::Models,
                        }),
                    )?;
                    commit_next(&runtime, &ctx, completed_null()).await
                }
            })
        };
        let task = define(
            "test.report",
            json!({ "phase": "report" }),
            vec![("report", report)],
            abort_plain(),
        );
        install(&setup, &task);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let id = create_task(root.as_ref(), &context(), &task, None).await;
        harness.wait_for_task(id, &context()).await.unwrap();
        wait_settled(&telemetry).await;
        let span = named(&spans(&telemetry), "pi.durable.phase")[0].clone();
        let id = js_of(&id);
        assert_eq!(
            span["events"],
            json!([
                {
                    "name": "pi.durable.report",
                    "attributes": { "type": "task_error", "extension": "task:test.report", "task.id": id },
                },
                {
                    "name": "pi.durable.report",
                    "attributes": { "type": "extension_error", "extension": "reporting-extension", "task.id": id },
                },
                { "name": "pi.durable.report", "attributes": { "type": "host_error", "task.id": id } },
            ])
        );
        {
            let reports = setup.reports.lock();
            assert_eq!(reports.len(), 3);
            assert!(reports.iter().all(|report| report.ptr_eq(&error)));
        }
        assert!(named(&spans(&telemetry), "pi.durable.report").is_empty());
        assert_eq!(
            metrics_named(&telemetry, "pi.durable.reports")
                .iter()
                .map(
                    |metric| json!({ "attributes": metric["attributes"], "value": metric["value"] })
                )
                .collect::<Vec<_>>(),
            [
                json!({ "attributes": { "type": "task_error" }, "value": 1 }),
                json!({ "attributes": { "type": "extension_error" }, "value": 1 }),
                json!({ "attributes": { "type": "host_error" }, "value": 1 }),
            ]
        );
        assert!(!stringify(&spans(&telemetry)).contains("private-report-payload"));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn reports_hook_failures_on_the_phase_and_clock_failures_without_a_phase_context() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let hook_error = plain_error("private-hook-error");
        {
            let hook_error = hook_error.clone();
            add_hooks(
                &setup.registry,
                &GENERATION_TASK,
                GenerationHooks {
                    before_request: Some(Arc::new(move |_request, _api, _ctx| {
                        let hook_error = hook_error.clone();
                        async move { Err(hook_error) }.boxed()
                    })),
                    ..Default::default()
                },
                Some("reporting-hooks"),
            );
        }
        setup.faux.set_responses(vec![answer("answer")]);
        let clock = Clock::default();
        let Tracked { harness, root } = open_tracked_with(
            Arc::new(MemoryStorage::new()),
            &setup,
            telemetry.clone(),
            clock.clone(),
        )
        .await;
        root.submit(input("input"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        let request = named(&spans(&telemetry), "pi.durable.phase")
            .into_iter()
            .find(|span| span["attributes"]["phase"] == "request")
            .unwrap();
        assert_contains(
            request["events"].as_array().unwrap(),
            &json!({
                "name": "pi.durable.report",
                "attributes": {
                    "type": "extension_error",
                    "extension": "reporting-hooks",
                    "task.id": request["attributes"]["task.id"],
                },
            }),
        );
        let clock_error = plain_error("private-clock-error");
        let clock_phase = {
            let (clock, clock_error) = (clock.clone(), clock_error.clone());
            handler(move |_task, runtime, ctx| {
                clock.fail(Some(clock_error.clone()));
                let _ = runtime.now();
                clock.fail(None);
                commit_next(&runtime, &ctx, completed_null())
            })
        };
        let task = define(
            "test.clock",
            json!({ "phase": "clock" }),
            vec![("clock", clock_phase)],
            abort_plain(),
        );
        install(&setup, &task);
        let id = create_task(root.as_ref(), &context(), &task, None).await;
        harness.wait_for_task(id, &context()).await.unwrap();
        wait_settled(&telemetry).await;
        let clock_span = spans(&telemetry)
            .into_iter()
            .find(|span| span["attributes"]["task.name"] == "test.clock")
            .unwrap();
        assert_eq!(clock_span["events"], json!([]));
        assert!(named(&spans(&telemetry), "pi.durable.report").is_empty());
        assert_eq!(
            report_counts(&telemetry),
            [
                json!({ "type": "extension_error" }),
                json!({ "type": "host_error" })
            ]
        );
        {
            let reports = setup.reports.lock();
            assert_eq!(reports.len(), 2);
            assert!(reports[0].ptr_eq(&hook_error));
            assert!(reports[1].ptr_eq(&clock_error));
        }
        assert!(!stringify(&spans(&telemetry)).contains("private-hook-error"));
        assert!(!stringify(&spans(&telemetry)).contains("private-clock-error"));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn counts_an_outside_span_session_failure_without_starting_a_span() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let Tracked { harness, root } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        let error = plain_error("private-storage-error");
        storage.fail_next_commit(error.clone());
        let id = root.id();
        let failed = commit_in(root.as_ref(), &context(), move |tx| {
            async move { tx.append_entry(id, EntryDraft::new("app.failed")).await }.boxed()
        })
        .await;
        assert!(failed.unwrap_err().ptr_eq(&error));
        harness.closed().await;
        wait_settled(&telemetry).await;
        {
            let reports = setup.reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&error));
        }
        assert!(telemetry.get_spans().is_empty());
        assert!(!stringify(&metrics(&telemetry)).contains("private-storage-error"));
        assert_eq!(
            report_counts(&telemetry),
            [json!({ "type": "storage_failed" })]
        );
    }

    #[tokio::test]
    async fn counts_reports_raised_with_a_noop_span_without_creating_a_root() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let error = plain_error("private-noop-report");
        let observation = {
            let error = error.clone();
            observe(harness.as_ref(), move |_publication| Err(error.clone()))
        };
        let id = root.id();
        commit_in(root.as_ref(), &context(), move |tx| {
            async move { tx.append_entry(id, EntryDraft::new("app.note")).await }.boxed()
        })
        .await
        .unwrap();
        {
            let reports = setup.reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&error));
        }
        assert!(telemetry.get_spans().is_empty());
        assert_eq!(
            report_counts(&telemetry),
            [json!({ "type": "listener_error" })]
        );
        observation.detach();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn attaches_synchronous_commit_listener_reports_to_the_active_submission_span() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        setup.faux.set_responses(vec![answer("answer")]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let error = plain_error("private-listener-error");
        let observation = {
            let error = error.clone();
            observe(harness.as_ref(), move |publication| {
                if appends_user(publication) {
                    return Err(error.clone());
                }
                Ok(None)
            })
        };
        root.submit(input("input"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        {
            let reports = setup.reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&error));
        }
        let span = named(&spans(&telemetry), "pi.durable.submit")[0].clone();
        assert_contains(
            span["events"].as_array().unwrap(),
            &json!({ "name": "pi.durable.report", "attributes": { "type": "listener_error" } }),
        );
        assert!(!stringify(&spans(&telemetry)).contains("private-listener-error"));
        observation.detach();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn preserves_async_listener_error_containment_and_report_counting() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        setup.faux.set_responses(vec![answer("answer")]);
        let Tracked { harness, root } =
            open_tracked(Arc::new(MemoryStorage::new()), &setup, telemetry.clone()).await;
        let failed = deferred::<()>();
        let observation = {
            let failed = failed.clone();
            observe(harness.as_ref(), move |publication| {
                if appends_user(publication) {
                    return Ok(Some(failed.promise.clone().boxed()));
                }
                Ok(None)
            })
        };
        root.submit(input("input"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        // Rust only: nothing is reported before the listener's work fails.
        assert!(setup.reports.lock().is_empty());
        let error = plain_error("private-async-listener-error");
        failed.reject(error.clone());
        wait_for(
            || setup.reports.lock().len() == 1 && all_settled(&telemetry),
            None,
        )
        .await;
        {
            let reports = setup.reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&error));
        }
        assert_eq!(
            report_counts(&telemetry),
            [json!({ "type": "listener_error" })]
        );
        assert!(!stringify(&spans(&telemetry)).contains("private-async-listener-error"));
        // Rust only: the report goes to the publication's context, whose submit span had settled.
        let span = named(&spans(&telemetry), "pi.durable.submit")[0].clone();
        assert!(
            !span["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["name"] == "pi.durable.report"),
            "{span}"
        );
        observation.detach();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn emits_replay_for_a_codemode_journal_result_without_rerunning_its_nested_tool() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let telemetry = InMemoryTelemetryContext::new();
        let storage = Arc::new(ControlledStorage::new());
        let sandbox = Arc::new(
            CodemodeSandbox::new(CodemodeSandboxOptions {
                base: CodemodeSandboxBaseOptions {
                    memory_limit_bytes: Some(64 * 1024 * 1024),
                    ..CodemodeSandboxBaseOptions::default()
                },
                ..CodemodeSandboxOptions::default()
            })
            .unwrap(),
        );
        let runs = Arc::new(AtomicUsize::new(0));
        let recover = Arc::new(AtomicBool::new(false));
        let reached = deferred::<()>();
        let mut options = CodemodeToolOptions::new(sandbox.clone());
        options.models = Some(false);
        add_tool(&setup.registry, create_codemode_tool(options), None);
        {
            let runs = runs.clone();
            add_tool(
                &setup.registry,
                tool(
                    "once",
                    no_parameters(),
                    execute(move |_args, _api, _ctx| {
                        runs.fetch_add(1, Ordering::SeqCst);
                        async { empty_output() }
                    }),
                ),
                None,
            );
        }
        {
            let (recover, reached) = (recover.clone(), reached.clone());
            let mut hold = tool(
                "hold",
                no_parameters(),
                execute(move |_args, _api, ctx| {
                    let (recover, reached) = (recover.clone(), reached.clone());
                    async move {
                        if !recover.load(Ordering::SeqCst) {
                            reached.resolve(());
                            aborted::<()>(ctx.abort_signal().expect("a signal").clone()).await?;
                        }
                        empty_output()
                    }
                }),
            );
            hold.replay = Some(ToolReplay::Safe);
            add_tool(&setup.registry, hold, None);
        }
        setup.faux.set_responses(vec![
            tool_reply(
                "codemode",
                json!({ "code": "await tools.once({}); await tools.hold({});" }),
            ),
            answer("done"),
        ]);
        let Tracked { harness, .. } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        let root = harness.root(&context(), None).await.unwrap();
        let submission = root.submit(input("run"), &context()).await.unwrap();
        let _ = reached.promise.clone().await;
        harness.close(&context()).await.unwrap();
        recover.store(true, Ordering::SeqCst);
        storage.reopen();
        let Tracked { harness, .. } =
            open_tracked(storage.clone(), &setup, telemetry.clone()).await;
        harness
            .submission(submission.id(), &context())
            .await
            .unwrap()
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        harness.wait_for_idle(&context()).await.unwrap();
        wait_settled(&telemetry).await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let replays: Vec<JsonValue> = spans(&telemetry)
            .iter()
            .flat_map(|span| span["events"].as_array().unwrap().clone())
            .filter(|event| event["name"] == "pi.durable.replay")
            .collect();
        assert_contains(
            &replays,
            &json!({ "name": "pi.durable.replay", "attributes": { "tool.name": "once" } }),
        );
        harness.close(&context()).await.unwrap();
        sandbox.close().await;
    }

    #[tokio::test]
    async fn reports_telemetry_adapters_that_throw_while_a_commit_is_published_and_the_commit_stands()
     {
        let idle = define(
            "test.telemetry-idle",
            json!({ "phase": "run" }),
            vec![("run", handler(|_task, _runtime, _ctx| async { Ok(()) }))],
            handler(|_task, _runtime, _ctx| async { Ok(()) }),
        );
        let telemetry = Arc::new(Noop {
            metrics: Some(Arc::new(ThrowingMetrics {
                counter: false,
                up_down_counter: true,
            })),
            failing_events: false,
        });
        let opened = open_tasks(
            Arc::new(MemoryStorage::new()),
            vec![AnyTask::new(idle.clone())],
            OpenTasksOptions {
                telemetry: Some(telemetry),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (harness, infos) = (opened.harness, opened.infos);
        let root = harness.root(&context(), None).await.unwrap();
        let view = root.watch(&context(), None).await.unwrap();
        let shown: Arc<Mutex<Vec<Option<pi_durable::types::EntryId>>>> = Arc::default();
        {
            let shown = shown.clone();
            view.start(Arc::new(on_value(
                move |call: crate::session_support::ValueCall<
                    pi_durable::harness::view::ConversationView,
                >,
                      _ctx| {
                    shown
                        .lock()
                        .push(call.value.entries.last().map(|entry| entry.id));
                    async { Ok(()) }
                },
            )))
            .unwrap();
        }
        let hosts: Arc<Mutex<Vec<pi_durable::types::Seq>>> = Arc::default();
        {
            let hosts = hosts.clone();
            observe(harness.as_ref(), move |publication| {
                hosts.lock().push(publication.seq);
                Ok(None)
            });
        }
        let failing = with_telemetry(
            Arc::new(Noop {
                metrics: None,
                failing_events: true,
            }),
            &context(),
        );
        let id = root.id();
        let (entry, task) = commit_in(root.as_ref(), &failing, move |tx| {
            async move {
                let entry = tx
                    .append_entry(
                        id,
                        EntryDraft {
                            data: Some(json!({})),
                            ..EntryDraft::new("note")
                        },
                    )
                    .await?;
                let task = tx
                    .create_task(
                        &idle,
                        JsonValue::Null,
                        TaskOptions::new(TaskOwnership::Conversation),
                    )
                    .await?;
                Ok((entry.id, task))
            }
            .boxed()
        })
        .await
        .unwrap();
        // The entry event, then the active-task metric; the report's own event throws too and is dropped.
        assert_eq!(
            *infos.lock(),
            [
                ReportInfo::HostError {
                    callback: HostCallback::Telemetry,
                    task: None,
                },
                ReportInfo::HostError {
                    callback: HostCallback::Telemetry,
                    task: None,
                },
            ]
        );
        assert_eq!(hosts.lock().len(), 1);
        flush().await;
        assert_eq!(*shown.lock(), [Some(entry)]);
        assert_eq!(
            js_of(&harness.get_task(task, &context()).await.unwrap().unwrap())["state"]["status"],
            "pending"
        );
        view.stop().await;
        harness.close(&context()).await.unwrap();
        assert!(matches!(harness.closed().await, SessionEnd::Closed));
    }

    #[tokio::test]
    async fn drops_a_report_s_own_metric_that_throws_after_onreport_got_the_report() {
        let telemetry = Arc::new(Noop {
            metrics: Some(Arc::new(ThrowingMetrics {
                counter: true,
                up_down_counter: false,
            })),
            failing_events: false,
        });
        let opened = open_tasks(
            Arc::new(MemoryStorage::new()),
            Vec::new(),
            OpenTasksOptions {
                telemetry: Some(telemetry),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (harness, reports, infos) = (opened.harness, opened.reports, opened.infos);
        let root = harness.root(&context(), None).await.unwrap();
        let bug = plain_error("listener bug");
        {
            let bug = bug.clone();
            observe(harness.as_ref(), move |_publication| Err(bug.clone()));
        }
        let id = root.id();
        commit_in(root.as_ref(), &context(), move |tx| {
            async move {
                tx.append_entry(
                    id,
                    EntryDraft {
                        data: Some(json!({})),
                        ..EntryDraft::new("note")
                    },
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        // The listener runs in the commit's dispatch; a throw escaping its report would be lost there.
        flush().await;
        {
            let reports = reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&bug));
        }
        assert_eq!(*infos.lock(), [ReportInfo::ListenerError]);
        harness.close(&context()).await.unwrap();
        assert!(matches!(harness.closed().await, SessionEnd::Closed));
    }
}
