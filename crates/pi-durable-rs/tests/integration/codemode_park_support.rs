//! A chat for code mode's park: code mode with counters on what a park costs, tools a gate parks until a test answers,
//! and helpers that read what the Harness committed. Also used by the process a kill test starts
//! (codemode_park_kill.rs).

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::codemode::codemode::{
    CODEMODE_JOURNAL_DOC, CODEMODE_RUN_DOC, CodemodeGlobal, CodemodeSandboxStart,
    CodemodeToolOptions, create_codemode_extension, create_codemode_tool,
};
use pi_durable_rs::documents::AnyDocToken;
use pi_durable_rs::env::{ExecutionEnv, ShellOutputSkip, ShellOutputWindow};
use pi_durable_rs::harness::define::{define_extension, define_tool};
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::parks::{BaseParks, ParkCarrier};
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    Agent, BeforeToolDecision, CommitValue, Conversation, ConversationHandle, Extension, GateSleep,
    Harness, NestedCallOptions, NestedToolCall, NestedToolExecutionResult, OutputChunk,
    RegistrySnapshot, RetainedOutput, SettledTask, Submission, ToolCaller, ToolDiagnostic,
    ToolExecutionApi, ToolExecutionResult, ToolHooks, ToolPark, ToolRegistration, ToolReplay,
    ToolReturn, ToolTaskOptions,
};
use pi_durable_rs::signals::{
    SignalDefinition, SignalResult, SignalState, SignalToken, define_signal,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::types::{
    CommitChangeFn, CommitOptions, ConversationId, CreatableTask, DocArgs, DocumentObserver,
    DocumentReader, DocumentWatch, EntryId, JoinPolicy, JsonObject, Session, Storage, StorageWrite,
    TaskId, TaskQuery, TaskRecord, TaskState, Tx, WakeReason,
};
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_durable_rs_ai::types::{StopReason, TextContent, TextOrImageContent};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::watch::{Closed, Listener, WatchCall, WatchError, WatchHandle};
use pi_durable_rs_codemode::types::CodemodeDeliverError;
use pi_durable_rs_codemode::{
    CodemodeOutcome, CodemodeResult, CodemodeRun, CodemodeRunOptions, CodemodeSandbox,
    CodemodeSandboxBaseOptions, CodemodeSandboxError, CodemodeSandboxOptions,
};
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{bool as bool_, obj, opt, str};
use regex::Regex;
use serde_json::{Map, Value, json};

use crate::chat_support::{
    ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat,
};
use crate::harness_support::add_hooks;
use crate::session_support::{BatchPredicate, ControlledStorage, context};
use crate::task_support::{Deferred, aborted, deferred, eventually};

/// The answer a gate waits for, under the key `ok` of the gated call's task.
pub static ANSWER: LazyLock<SignalToken> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "test.answer".to_owned(),
        version: 1,
        schema: obj([("allow", bool_().into())]).typed::<Value>(),
        migrate: None,
    })
    .expect("a valid signal")
});

/// The signal the `parker` tool sleeps on in `execute()`, under the key `go`.
pub static GO: LazyLock<SignalToken> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "test.go".to_owned(),
        version: 1,
        schema: obj([("text", str().into())]).typed::<Value>(),
        migrate: None,
    })
    .expect("a valid signal")
});

pub fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

/// One code mode tool call with `code`, under `id`.
pub fn script_call(code: &str, id: &str) -> pi_durable_rs_ai::types::ToolCall {
    let mut args = Map::new();
    args.insert("code".to_owned(), json!(code));
    faux_tool_call(
        "codemode",
        args,
        FauxToolCallOptions {
            id: Some(id.to_owned()),
        },
    )
}

/// The model's tool-calling answer: one code mode call with `code`.
pub fn script(code: &str) -> FauxResponseStep {
    faux_assistant_message(
        script_call(code, "s1"),
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::ToolUse),
            ..FauxAssistantMessageOptions::default()
        },
    )
    .into()
}

/// What a park costs and what ran, counted where it happens.
#[derive(Default)]
pub struct Counters {
    /// VMs started (`sandbox.start()`), and VMs whose run ended (its `result` settled).
    pub vm_starts: AtomicUsize,
    pub vm_ends: AtomicUsize,
    /// `pi.live` watches code mode acquired.
    pub watches: AtomicUsize,
    /// Reads of the watched `pi.live` value: one per nested slot status a park check looks up.
    pub slot_reads: AtomicUsize,
    /// Nested calls code mode started or found again by key.
    pub execute_tools: AtomicUsize,
    /// Runs of a tool's body, by label: the effects a park must never repeat.
    pub effects: Mutex<IndexMap<String, usize>>,
    /// Each pass of the gate: `<label>:<pass>`, `pass` one of `park`, `allow`, `deny`.
    pub passes: Mutex<Vec<String>>,
    /// The gated calls' tasks by label, as their gate saw them.
    pub gated: Mutex<IndexMap<String, TaskId>>,
    /// The code mode calls' tasks, one per attempt.
    pub attempts: Mutex<Vec<TaskId>>,
    /// Runs of the `hold()` global: an effect a park must never repeat.
    pub holds: AtomicUsize,
    /// Results a gated call's `afterTool` saw, by label: the place a mailbox withdraws its request.
    pub withdrawn: Mutex<Vec<String>>,
}

impl Counters {
    pub fn vm_starts(&self) -> usize {
        self.vm_starts.load(Ordering::SeqCst)
    }

    pub fn vm_ends(&self) -> usize {
        self.vm_ends.load(Ordering::SeqCst)
    }

    pub fn watches(&self) -> usize {
        self.watches.load(Ordering::SeqCst)
    }

    pub fn slot_reads(&self) -> usize {
        self.slot_reads.load(Ordering::SeqCst)
    }

    pub fn holds(&self) -> usize {
        self.holds.load(Ordering::SeqCst)
    }

    /// The effects by label, as a JSON object.
    pub fn effects(&self) -> Value {
        Value::Object(
            self.effects
                .lock()
                .iter()
                .map(|(label, count)| (label.clone(), json!(count)))
                .collect(),
        )
    }

    pub fn passes(&self) -> Vec<String> {
        self.passes.lock().clone()
    }

    pub fn gated(&self, label: &str) -> Option<TaskId> {
        self.gated.lock().get(label).copied()
    }

    pub fn attempts(&self) -> usize {
        self.attempts.lock().len()
    }
}

/// A test hook: the chat waits for it where it calls it.
pub type Hook<A> = Arc<dyn Fn(A) -> BoxFuture<'static, ()> + Send + Sync>;

/// A hook slot a test sets and clears. A hook runs on the runtime that set it, the test's: the chat calls it from the
/// Session's own thread, where a hook that flushes (`eventually()`) would wait on itself.
pub struct Slot<A>(Mutex<Option<(Hook<A>, tokio::runtime::Handle)>>);

impl<A> Default for Slot<A> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<A: Send + 'static> Slot<A> {
    pub fn set<F, Fut>(&self, hook: F)
    where
        F: Fn(A) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let hook: Hook<A> = Arc::new(move |argument| hook(argument).boxed());
        *self.0.lock() = Some((hook, tokio::runtime::Handle::current()));
    }

    pub fn clear(&self) {
        *self.0.lock() = None;
    }

    /// Run the hook, if set.
    pub fn run(&self, argument: A) -> BoxFuture<'static, ()> {
        let hook = self.0.lock().clone();
        match hook {
            Some((hook, runtime)) => {
                let running = runtime.spawn(hook(argument));
                async move { running.await.expect("the hook runs") }.boxed()
            }
            None => async {}.boxed(),
        }
    }
}

/// Test hooks: before each code mode attempt runs, and before a nested call's handle reaches code mode.
#[derive(Default)]
pub struct Hooks {
    pub before_attempt: Slot<()>,
    pub before_handle: Slot<String>,
    /// In each run of the `gated` tool's body, before it answers.
    pub gated_body: Slot<String>,
    /// In each pass of the gate, before it reads its answer.
    pub before_gate: Slot<String>,
    /// Before a VM's result reaches code mode, after the run finished.
    pub before_run_result: Slot<()>,
    /// After code mode acquired its `pi.live` watch, before it gets it.
    pub after_watch: Slot<()>,
    /// After each document read (`api.snapshot()`), with the family member's key, if any.
    pub after_snapshot: Slot<Option<String>>,
    pub before_result: Slot<TaskId>,
}

/// The options of [`park_chat`].
#[derive(Clone, Copy)]
pub struct ParkChatOptions {
    /// False: the code mode tool alone, without the extension's deadline task.
    pub extension: bool,
    pub models: bool,
}

impl Default for ParkChatOptions {
    fn default() -> Self {
        Self {
            extension: true,
            models: false,
        }
    }
}

/// The Harness clock: tests move it.
#[derive(Clone)]
pub struct Clock(Arc<Mutex<f64>>);

impl Clock {
    pub fn now(&self) -> f64 {
        *self.0.lock()
    }

    pub fn advance(&self, ms: f64) {
        *self.0.lock() += ms;
    }
}

/// A chat with code mode and the test tools of [`park_chat`].
pub struct ParkChat {
    pub setup: ChatSetup,
    pub sandbox: Arc<CodemodeSandbox>,
    pub counters: Arc<Counters>,
    pub clock: Clock,
    pub hooks: Arc<Hooks>,
    pub notes: Arc<Mutex<Vec<Value>>>,
    /// Tool names the gate parks, `gated` and any a test adds.
    pub gated_names: Arc<Mutex<HashSet<String>>>,
    slows: Arc<Mutex<IndexMap<String, Deferred>>>,
    held: Arc<Mutex<Deferred<String>>>,
}

impl ParkChat {
    /// Let the `slow` call `label` answer.
    pub fn release(&self, label: &str) {
        slow(&self.slows, label).resolve(());
    }

    /// Answer every `hold()` waiting now with `value`; later ones wait again.
    pub fn unhold(&self, value: &str) {
        let mut held = self.held.lock();
        held.resolve(value.to_owned());
        *held = deferred();
    }
}

fn slow(slows: &Mutex<IndexMap<String, Deferred>>, label: &str) -> Deferred {
    slows
        .lock()
        .entry(label.to_owned())
        .or_insert_with(deferred)
        .clone()
}

/// A sandbox that counts the VMs it starts and ends, and holds each run's result until `before_run_result` lets it.
struct CountedSandbox {
    sandbox: Arc<CodemodeSandbox>,
    counters: Arc<Counters>,
    hooks: Arc<Hooks>,
}

impl CodemodeSandboxStart for CountedSandbox {
    fn start(
        &self,
        code: &str,
        options: CodemodeRunOptions,
    ) -> Result<Arc<dyn CodemodeRun>, CodemodeSandboxError> {
        self.counters.vm_starts.fetch_add(1, Ordering::SeqCst);
        let run = CodemodeSandboxStart::start(self.sandbox.as_ref(), code, options)?;
        let counters = self.counters.clone();
        let ended = run.clone();
        tokio::spawn(async move {
            ended.result().await;
            counters.vm_ends.fetch_add(1, Ordering::SeqCst);
        });
        Ok(Arc::new(CountedRun {
            run,
            hooks: self.hooks.clone(),
        }))
    }
}

/// The run as code mode sees it: its result settles once `before_run_result` lets it, as a slow sandbox's would.
struct CountedRun {
    run: Arc<dyn CodemodeRun>,
    hooks: Arc<Hooks>,
}

#[async_trait::async_trait]
impl CodemodeRun for CountedRun {
    async fn result(&self) -> CodemodeResult {
        let result = self.run.result().await;
        self.hooks.before_run_result.run(()).await;
        result
    }

    fn finished(&self) -> bool {
        self.run.finished()
    }

    fn deliver(
        &self,
        seq: u64,
        now: f64,
        id: u64,
        outcome: CodemodeOutcome,
    ) -> Result<(), CodemodeDeliverError> {
        self.run.deliver(seq, now, id, outcome)
    }
}

fn parameters() -> Value {
    obj([("label", opt(str()).into())]).into_value()
}

/// A tool's `execute`, given its label.
type Body = Arc<
    dyn Fn(
            String,
            Arc<dyn ToolExecutionApi>,
            Context,
        ) -> BoxFuture<'static, Result<ToolReturn, AbortReason>>
        + Send
        + Sync,
>;

fn tool(name: &str, replay: ToolReplay, body: Body) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: name.to_owned(),
        parameters: parameters(),
        constrained_sampling: None,
        namespace: None,
        replay: Some(replay),
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        subject: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(move |args, api, call_context| {
            let label = args
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            body(label, api, call_context)
        }),
        cancel: None,
    })
}

pub fn text(value: impl Into<String>) -> ToolReturn {
    ToolReturn::Result(ToolExecutionResult {
        output: Some(vec![TextOrImageContent::Text(TextContent::new(value.into()))].into()),
        ..ToolExecutionResult::default()
    })
}

/// `String(value)` of a nested call's structured output.
fn string_of(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(value) => pi_durable_rs_js::stringify(value),
        None => "undefined".to_owned(),
    }
}

/// A chat with code mode (with its deadline task, as `create_codemode_extension()` installs it, unless `extension` is
/// false: the tool alone) and these tools, each counting its body's runs in `effects` by label:
/// - `gated` (replay-safe): a gate parks it until `ANSWER` under `ok` allows or denies it; returns `gated <label>`;
/// - `charge` (not replay-safe): returns `charge <label>` at once, a paid effect a test may gate (`gated_names`);
/// - `fast`: returns `fast <label>` at once;
/// - `slow`: returns `slow <label>` once `release(label)` was called;
/// - `parker` (replay-safe): parks in `execute()` on `GO` under `go`, returns `parker <text>`;
/// - `nesting` (replay-safe): calls `gated` and waits for it, holding its invocation (a grandchild);
/// - `parking` (replay-safe): starts `gated` and parks on it (`wait`), returning its result once woken.
pub fn park_chat(options: ParkChatOptions) -> ParkChat {
    let setup = chat_setup(RegisterFauxProviderOptions::default());
    let clock = Clock(Arc::new(Mutex::new(1_000_000.0)));
    let read = clock.clone();
    setup.set_now(move || read.now());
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
    let counters: Arc<Counters> = Arc::default();
    let hooks: Arc<Hooks> = Arc::default();
    let counted_sandbox = Arc::new(CountedSandbox {
        sandbox: sandbox.clone(),
        counters: counters.clone(),
        hooks: hooks.clone(),
    });
    let notes: Arc<Mutex<Vec<Value>>> = Arc::default();
    let held: Arc<Mutex<Deferred<String>>> = Arc::new(Mutex::new(deferred()));
    let globals = {
        let notes = notes.clone();
        let held = held.clone();
        let counters = counters.clone();
        vec![
            CodemodeGlobal {
                name: "note".to_owned(),
                spread: None,
                execute: Arc::new(move |args, _api, _context| {
                    notes.lock().push(args.clone().unwrap_or(Value::Null));
                    async move { Ok(args) }.boxed()
                }),
            },
            CodemodeGlobal {
                name: "hold".to_owned(),
                spread: None,
                execute: Arc::new(move |_args, _api, _context| {
                    counters.holds.fetch_add(1, Ordering::SeqCst);
                    let promise = held.lock().promise.clone();
                    async move { Ok(Some(Value::String(promise.await?))) }.boxed()
                }),
            },
        ]
    };
    let mut codemode_options = CodemodeToolOptions::new(counted_sandbox);
    codemode_options.models = Some(options.models);
    codemode_options.globals = Some(globals);
    let counted = |tool: ToolRegistration| -> ToolRegistration {
        if tool.name != "codemode" {
            return tool;
        }
        let inner = tool.execute.clone();
        let counters = counters.clone();
        let hooks = hooks.clone();
        ToolRegistration {
            execute: Arc::new(move |args, api, call_context| {
                let inner = inner.clone();
                let counters = counters.clone();
                let hooks = hooks.clone();
                async move {
                    counters.attempts.lock().push(api.task_id());
                    hooks.before_attempt.run(()).await;
                    let api: Arc<dyn ToolExecutionApi> = Arc::new(Instrumented {
                        api,
                        counters,
                        hooks,
                    });
                    inner(args, api, call_context).await
                }
                .boxed()
            }),
            ..tool
        }
    };
    if options.extension {
        let mut extension = create_codemode_extension(codemode_options);
        extension.tools = extension
            .tools
            .map(|tools| tools.into_iter().map(counted).collect());
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
    } else {
        let mut extension = Extension::new("codemode");
        extension.tools = Some(vec![counted(create_codemode_tool(codemode_options))]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
    }
    let gated_names: Arc<Mutex<HashSet<String>>> =
        Arc::new(Mutex::new(HashSet::from(["gated".to_owned()])));
    let effect = {
        let counters = counters.clone();
        move |label: &str| {
            *counters.effects.lock().entry(label.to_owned()).or_insert(0) += 1;
        }
    };
    let slows: Arc<Mutex<IndexMap<String, Deferred>>> = Arc::default();
    let tools = vec![
        tool("gated", ToolReplay::Safe, {
            let hooks = hooks.clone();
            let effect = effect.clone();
            Arc::new(move |label, _api, _context| {
                let hooks = hooks.clone();
                let effect = effect.clone();
                async move {
                    hooks.gated_body.run(label.clone()).await;
                    effect(&label);
                    Ok(text(format!("gated {label}")))
                }
                .boxed()
            })
        }),
        tool("charge", ToolReplay::Unsafe, {
            let effect = effect.clone();
            Arc::new(move |label, _api, _context| {
                effect(&label);
                async move { Ok(text(format!("charge {label}"))) }.boxed()
            })
        }),
        tool("fast", ToolReplay::Unsafe, {
            let effect = effect.clone();
            Arc::new(move |label, _api, _context| {
                effect(&label);
                async move { Ok(text(format!("fast {label}"))) }.boxed()
            })
        }),
        tool("slow", ToolReplay::Unsafe, {
            let effect = effect.clone();
            let slows = slows.clone();
            Arc::new(move |label, _api, call_context| {
                let effect = effect.clone();
                let gate = slow(&slows, &label).promise;
                async move {
                    let signal = call_context.abort_signal().cloned().expect("a call signal");
                    tokio::select! {
                        released = gate => released?,
                        stopped = aborted::<()>(signal) => stopped?,
                    }
                    effect(&label);
                    Ok(text(format!("slow {label}")))
                }
                .boxed()
            })
        }),
        tool("parker", ToolReplay::Safe, {
            let effect = effect.clone();
            Arc::new(move |label, api, call_context| {
                let effect = effect.clone();
                async move {
                    let state = api.read_signal(&GO, "go", &call_context).await?;
                    let Some(SignalState::Value { value }) = state else {
                        return Ok(ToolReturn::park(ToolPark::Sleep {
                            checkpoint: None,
                            until: None,
                            signals: Some(vec![GO.key("go").unwrap()]),
                        }));
                    };
                    effect(&label);
                    Ok(text(format!(
                        "parker {}",
                        value["text"].as_str().unwrap_or_default()
                    )))
                }
                .boxed()
            })
        }),
        tool(
            "nesting",
            ToolReplay::Safe,
            Arc::new(|label, api, call_context| {
                async move {
                    let nested = api
                        .execute_tool(
                            "gated",
                            json!({ "label": label }),
                            &call_context,
                            Some(NestedCallOptions {
                                key: Some("g".to_owned()),
                                ..NestedCallOptions::default()
                            }),
                        )
                        .await?;
                    Ok(text(format!(
                        "nesting {}",
                        string_of(nested.structured_output.as_ref())
                    )))
                }
                .boxed()
            }),
        ),
        tool(
            "parking",
            ToolReplay::Safe,
            Arc::new(|label, api, call_context| {
                async move {
                    let nested = api
                        .execute_tool_started(
                            "gated",
                            json!({ "label": label }),
                            &call_context,
                            Some(NestedCallOptions {
                                key: Some("g".to_owned()),
                                ..NestedCallOptions::default()
                            }),
                        )
                        .await?;
                    if api.wake().is_none() {
                        return Ok(ToolReturn::park(ToolPark::Wait {
                            checkpoint: None,
                            on: vec![nested.task_id()],
                            policy: JoinPolicy::Any,
                        }));
                    }
                    let result = nested.result(&call_context).await?;
                    Ok(text(format!(
                        "parking {}",
                        string_of(result.structured_output.as_ref())
                    )))
                }
                .boxed()
            }),
        ),
    ];
    let mut extension = Extension::new("test-tools");
    extension.tools = Some(tools);
    setup
        .registry
        .install(Arc::new(define_extension(extension)))
        .unwrap();
    let gate_names = gated_names.clone();
    let gate_counters = counters.clone();
    let gate_hooks = hooks.clone();
    let withdrawn = counters.clone();
    add_hooks(
        &setup.registry,
        &TOOL_TASK,
        ToolHooks {
            before_tool: Some(Arc::new(move |call, api, hook_context| {
                let names = gate_names.clone();
                let counters = gate_counters.clone();
                let hooks = gate_hooks.clone();
                async move {
                    if !names.lock().contains(&call.call.name) {
                        return Ok(None);
                    }
                    let label = label_of(&call.call.arguments.to_value());
                    hooks.before_gate.run(label.clone()).await;
                    let state = api.read_signal(&ANSWER, "ok", &hook_context).await?;
                    let pass = match &state {
                        None => "park",
                        Some(SignalState::Value { value }) if value["allow"] == json!(true) => {
                            "allow"
                        }
                        Some(_) => "deny",
                    };
                    counters.passes.lock().push(format!("{label}:{pass}"));
                    counters.gated.lock().insert(label, api.task_id());
                    Ok(match pass {
                        "park" => Some(BeforeToolDecision {
                            sleep: Some(GateSleep {
                                until: None,
                                signals: Some(vec![ANSWER.key("ok").unwrap()]),
                            }),
                            ..BeforeToolDecision::default()
                        }),
                        "allow" => None,
                        _ => Some(BeforeToolDecision {
                            block: Some("denied".to_owned()),
                            ..BeforeToolDecision::default()
                        }),
                    })
                }
                .boxed()
            })),
            after_tool: Some(Arc::new(move |call, result, _api, _context| {
                if call.call.name == "gated" && result.is_error == Some(true) {
                    withdrawn
                        .withdrawn
                        .lock()
                        .push(label_of(&call.call.arguments.to_value()));
                }
                async { Ok(None) }.boxed()
            })),
        },
        None,
    );
    ParkChat {
        setup,
        sandbox,
        counters,
        clock,
        hooks,
        notes,
        gated_names,
        slows,
        held,
    }
}

/// `String(call.arguments.label ?? "")`.
fn label_of(arguments: &Value) -> String {
    match arguments.get("label") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(label)) => label.clone(),
        Some(other) => pi_durable_rs_js::stringify(other),
    }
}

/// `api` with counted calls and the test's hooks.
struct Instrumented {
    api: Arc<dyn ToolExecutionApi>,
    counters: Arc<Counters>,
    hooks: Arc<Hooks>,
}

impl DocumentReader for Instrumented {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        let key = args.key.clone();
        let read = self.api.snapshot(token, args, context);
        let hooks = self.hooks.clone();
        async move {
            let value = read.await;
            hooks.after_snapshot.run(key).await;
            value
        }
        .boxed()
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        self.api.snapshot_as_of(token, args, at, context)
    }
}

impl DocumentObserver for Instrumented {
    fn watch_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        self.counters.watches.fetch_add(1, Ordering::SeqCst);
        let acquired = self.api.watch_doc(token, args, context);
        let counters = self.counters.clone();
        let hooks = self.hooks.clone();
        async move {
            let Some(watch) = acquired.await? else {
                return Ok(None);
            };
            hooks.after_watch.run(()).await;
            Ok(Some(
                Arc::new(CountedWatch { watch, counters }) as DocumentWatch
            ))
        }
        .boxed()
    }
}

/// A watch whose value is counted at each read: code mode reads it once per slot status it looks up.
struct CountedWatch {
    watch: DocumentWatch,
    counters: Arc<Counters>,
}

impl WatchHandle<JsonObject> for CountedWatch {
    fn value(&self) -> JsonObject {
        self.counters.slot_reads.fetch_add(1, Ordering::SeqCst);
        self.watch.value()
    }

    fn start(&self, listener: Listener<WatchCall<JsonObject>>) -> Result<(), WatchError> {
        self.watch.start(listener)
    }

    fn stop(&self) -> Closed {
        self.watch.stop()
    }

    fn closed(&self) -> Closed {
        self.watch.closed()
    }
}

impl ParkCarrier for Instrumented {
    fn base_parks(&self) -> Option<BaseParks> {
        self.api.base_parks()
    }
}

/// A nested call whose result waits for `before_result` first.
struct HookedNestedCall {
    nested: Arc<dyn NestedToolCall>,
    hooks: Arc<Hooks>,
}

impl NestedToolCall for HookedNestedCall {
    fn task_id(&self) -> TaskId {
        self.nested.task_id()
    }

    fn result<'a>(
        &'a self,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
        async move {
            self.hooks.before_result.run(self.nested.task_id()).await;
            self.nested.result(context).await
        }
        .boxed()
    }
}

impl ToolExecutionApi for Instrumented {
    fn task_id(&self) -> TaskId {
        self.api.task_id()
    }
    fn conversation_id(&self) -> ConversationId {
        self.api.conversation_id()
    }
    fn call_id(&self) -> &str {
        self.api.call_id()
    }
    fn caller(&self) -> ToolCaller {
        self.api.caller()
    }
    fn wake(&self) -> Option<WakeReason> {
        self.api.wake()
    }
    fn checkpoint(&self) -> Option<Value> {
        self.api.checkpoint()
    }
    fn registry(&self) -> Arc<dyn RegistrySnapshot> {
        self.api.registry()
    }
    fn agent<'a>(&'a self, context: &'a Context) -> BoxFuture<'a, Result<Agent, AbortReason>> {
        self.api.agent(context)
    }
    fn models(&self) -> Arc<dyn Models> {
        self.api.models()
    }
    fn env(&self) -> Option<Arc<dyn ExecutionEnv>> {
        self.api.env()
    }
    fn now(&self) -> Result<f64, AbortReason> {
        self.api.now()
    }
    fn output(
        &self,
        chunk: OutputChunk<'_>,
        skipped: Option<ShellOutputSkip>,
    ) -> Result<(), AbortReason> {
        self.api.output(chunk, skipped)
    }
    fn output_window(&self) -> Option<ShellOutputWindow> {
        self.api.output_window()
    }
    fn retained_output(&self) -> Result<RetainedOutput, AbortReason> {
        self.api.retained_output()
    }
    fn diagnostic(&self, diagnostic: ToolDiagnostic) -> Result<(), AbortReason> {
        self.api.diagnostic(diagnostic)
    }
    fn details<'a>(
        &'a self,
        value: Value,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<(), AbortReason>> {
        self.api.details(value, context)
    }
    fn commit(
        &self,
        change: CommitChangeFn<'static, CommitValue>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>> {
        self.api.commit(change, context, options)
    }
    fn memo<'a>(
        &'a self,
        name: &'a str,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<Value>, AbortReason>> {
        self.api.memo(name, context)
    }
    fn memo_or<'a>(
        &'a self,
        name: &'a str,
        candidate: Value,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Value, AbortReason>> {
        self.api.memo_or(name, candidate, context)
    }
    fn read_signal<'a>(
        &'a self,
        token: &'a SignalToken,
        key: &'a str,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<SignalState>, AbortReason>> {
        self.api.read_signal(token, key, context)
    }
    fn create_task<'a>(
        &'a self,
        task: &'a dyn CreatableTask,
        input: Value,
        options: ToolTaskOptions,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<TaskId, AbortReason>> {
        self.api.create_task(task, input, options, context)
    }
    fn get_task<'a>(
        &'a self,
        id: TaskId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<TaskRecord>, AbortReason>> {
        self.api.get_task(id, context)
    }
    fn wait_for_task<'a>(
        &'a self,
        id: TaskId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<SettledTask, AbortReason>> {
        self.api.wait_for_task(id, context)
    }
    fn conversation<'a>(
        &'a self,
        id: ConversationId,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
        self.api.conversation(id, context)
    }
    fn execute_tool<'a>(
        &'a self,
        name: &'a str,
        args: Value,
        context: &'a Context,
        options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
        self.counters.execute_tools.fetch_add(1, Ordering::SeqCst);
        self.api.execute_tool(name, args, context, options)
    }
    fn execute_tool_started<'a>(
        &'a self,
        name: &'a str,
        args: Value,
        context: &'a Context,
        options: Option<NestedCallOptions>,
    ) -> BoxFuture<'a, Result<Arc<dyn NestedToolCall>, AbortReason>> {
        self.counters.execute_tools.fetch_add(1, Ordering::SeqCst);
        async move {
            let made = self
                .api
                .execute_tool_started(name, args, context, options)
                .await?;
            self.hooks.before_handle.run(name.to_owned()).await;
            Ok(Arc::new(HookedNestedCall {
                nested: made,
                hooks: self.hooks.clone(),
            }) as Arc<dyn NestedToolCall>)
        }
        .boxed()
    }
}

/// Memory storage that runs `run` once, synchronously as memory adopts the commit that parks a gated call: after that
/// commit, before any watch delivers it (deliveries run later), so before code mode can see the call parked.
pub fn on_gated_park(storage: &ControlledStorage, run: impl FnOnce() + Send + 'static) {
    let predicate: BatchPredicate = Box::new(|writes| writes.iter().any(parks_gated));
    storage.on_batch(predicate, Box::new(run));
}

fn parks_gated(write: &StorageWrite) -> bool {
    let StorageWrite::Task { value } = write else {
        return false;
    };
    matches!(value.state, TaskState::Sleeping { .. })
        && value.input["kind"] == "nested"
        && value.input["call"]["name"] == "gated"
}

/// Open the chat over `storage`, scheduling on.
pub async fn open_park(chat: &ParkChat, storage: Arc<dyn Storage>) -> OpenedChat {
    let opened = open_chat(storage, &chat.setup, OpenChatOptions::default())
        .await
        .unwrap();
    opened.harness.resume().unwrap();
    opened
}

/// What `start()` opened, and the submission it made.
pub struct Started {
    pub harness: Arc<dyn Harness>,
    pub root: Arc<dyn Conversation>,
    pub submission: Arc<dyn Submission>,
}

/// Open the chat over `storage`, answering a first prompt with `code` and the next with `done`, and submit it.
pub async fn start_on(chat: &ParkChat, code: &str, storage: Arc<dyn Storage>) -> Started {
    chat.setup.faux.set_responses(vec![script(code), done()]);
    let opened = open_park(chat, storage).await;
    let submission = opened.root.submit(input("go"), &context()).await.unwrap();
    Started {
        harness: opened.harness,
        root: opened.root,
        submission,
    }
}

/// [`start_on`] a new in-memory storage.
pub async fn start(chat: &ParkChat, code: &str) -> Started {
    start_on(chat, code, Arc::new(MemoryStorage::new())).await
}

/// The settled submission's status: `done` or `unanswered`.
pub async fn settled(submission: &dyn Submission) -> String {
    let settled = submission.wait(&context()).await.unwrap();
    serde_json::to_value(&settled).unwrap()["status"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// `harness.commit(change, context)`.
pub async fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> T {
    try_harness_commit(harness, f).await.unwrap()
}

/// `harness.commit(change, context)`, its failure returned: a Harness whose process died fails it.
pub async fn try_harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
        .await
}

/// The tasks of kind `kind`, in creation order.
pub async fn tasks_of(harness: &dyn Harness, kind: &str) -> Vec<TaskRecord> {
    try_tasks_of(harness, kind).await.unwrap()
}

/// The tasks of kind `kind`, in creation order, the read's failure returned.
pub async fn try_tasks_of(
    harness: &dyn Harness,
    kind: &str,
) -> Result<Vec<TaskRecord>, AbortReason> {
    let kind = kind.to_owned();
    try_harness_commit(harness, move |tx| {
        async move {
            let query = TaskQuery {
                kind: Some(kind),
                ..TaskQuery::default()
            };
            Ok(tx.scan_tasks(query, 1000, None).await?.items)
        }
        .boxed()
    })
    .await
}

/// The code mode call's task: the newest model-issued tool call.
pub async fn script_task(harness: &dyn Harness) -> TaskId {
    find_script_task(harness).await.expect("a code mode call")
}

/// The code mode call's task, once there is one.
pub async fn find_script_task(harness: &dyn Harness) -> Option<TaskId> {
    try_find_script_task(harness).await.unwrap()
}

async fn try_find_script_task(harness: &dyn Harness) -> Result<Option<TaskId>, AbortReason> {
    // The newest: a conversation's earlier runs left theirs.
    Ok(try_tasks_of(harness, &TOOL_TASK.definition.name)
        .await?
        .into_iter()
        .rev()
        .find(|task| task.input["kind"] == "model")
        .map(|task| task.id))
}

/// Every nested call's task by `<name>:<label>`, in creation order, whatever its state.
pub async fn nested_by_label(harness: &dyn Harness) -> IndexMap<String, TaskId> {
    tasks_of(harness, &TOOL_TASK.definition.name)
        .await
        .into_iter()
        .filter(|task| task.input["kind"] == "nested")
        .map(|task| {
            let call = &task.input["call"];
            let name = call["name"].as_str().unwrap_or_default();
            let label = label_of(&call["arguments"]);
            (format!("{name}:{label}"), task.id)
        })
        .collect()
}

/// The task's status, `None` for none.
pub async fn status_of(harness: &dyn Harness, id: TaskId) -> Option<&'static str> {
    harness
        .get_task(id, &context())
        .await
        .unwrap()
        .map(|task| task.state.status().as_str())
}

/// The tasks the code mode call waits on, when it is parked: its task `waiting`.
pub async fn parked_call(harness: &dyn Harness) -> Option<Vec<TaskId>> {
    try_parked_call(harness).await.unwrap()
}

/// [`parked_call`], the reads' failure returned.
pub async fn try_parked_call(harness: &dyn Harness) -> Result<Option<Vec<TaskId>>, AbortReason> {
    let Some(task) = try_find_script_task(harness).await? else {
        return Ok(None);
    };
    Ok(match harness.get_task(task, &context()).await? {
        Some(TaskRecord {
            state: TaskState::Waiting { on, .. },
            ..
        }) => Some(on),
        _ => None,
    })
}

/// Wait (on Harness state, flushing turns) until the code mode call is parked on exactly `count` tasks, and the
/// Session inactive.
pub async fn until_parked(harness: &dyn Harness, count: usize) -> Vec<TaskId> {
    until_parked_where(harness, |on| on.len() == count && !harness.wake().active).await
}

/// Until the code mode call's wait is stored.
pub async fn until_waiting(harness: &dyn Harness) -> Vec<TaskId> {
    until_parked_where(harness, |_| true).await
}

/// Wait (on Harness state, flushing turns) until the code mode call is parked and `holds` for the tasks it waits on.
async fn until_parked_where(
    harness: &dyn Harness,
    holds: impl Fn(&[TaskId]) -> bool + Sync,
) -> Vec<TaskId> {
    let found: Mutex<Option<Vec<TaskId>>> = Mutex::new(None);
    eventually(|| {
        let found = &found;
        let holds = &holds;
        async move {
            let parked = parked_call(harness).await;
            let done = parked.as_deref().is_some_and(holds);
            *found.lock() = parked;
            done
        }
        .boxed()
    })
    .await;
    found.into_inner().unwrap()
}

/// Wait until the task has `status`.
pub async fn until_task(harness: &dyn Harness, id: TaskId, status: &str) {
    eventually(|| async move { status_of(harness, id).await == Some(status) }.boxed()).await;
}

/// Deliver the gate's answer to the gated call `label`.
pub async fn answer(harness: &dyn Harness, label: &str, allow: bool) -> SignalResult {
    let id = nested_by_label(harness).await[&format!("gated:{label}")];
    signal(harness, id, &ANSWER, "ok", json!({ "allow": allow })).await
}

/// `harness.signal(task, token, key, value)`.
pub async fn signal(
    harness: &dyn Harness,
    task: TaskId,
    token: &SignalToken,
    key: &str,
    value: Value,
) -> SignalResult {
    harness
        .signal(task, token, key, value, &context())
        .await
        .unwrap()
}

/// The JSON of a document owned by `owner`.
pub async fn snapshot(
    harness: &dyn Harness,
    token: AnyDocToken,
    owner: impl pi_durable_rs::types::Id,
) -> Option<Value> {
    harness
        .snapshot(&token, DocArgs::owned(owner), &context())
        .await
        .unwrap()
        .map(|value| value.to_value())
}

/// The journal's entries: VM call IDs in delivery order.
pub async fn journal_ids(harness: &dyn Harness, task: TaskId) -> Option<Vec<u64>> {
    let journal = snapshot(harness, CODEMODE_JOURNAL_DOC.erased(), task).await?;
    Some(
        journal["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["id"].as_u64().unwrap())
            .collect(),
    )
}

/// Whether the call stored an outcome.
pub async fn has_result(harness: &dyn Harness, task: TaskId) -> bool {
    snapshot(harness, CODEMODE_RUN_DOC.erased(), task)
        .await
        .is_some_and(|run| run.get("result").is_some())
}

static HEADER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^Script (completed|failed)\nWall time [\d.]+ seconds\nOutput:\n").unwrap()
});

/// The code mode call's result text without its header, and whether it is an error.
#[derive(Debug, Clone, PartialEq)]
pub struct ScriptResult {
    pub text: String,
    pub is_error: bool,
}

/// The first tool result's model message, as JSON.
pub async fn tool_result_message(harness: &dyn Harness) -> Value {
    let root = harness
        .conversation(ConversationId(1), &context())
        .await
        .unwrap()
        .unwrap();
    let entries = all_entries(root.as_ref(), None).await.unwrap();
    let entry = entries
        .iter()
        .find(|candidate| candidate.kind == "pi.tool-result")
        .expect("a tool result");
    serde_json::to_value(&entry.model.as_ref().unwrap()[0]).unwrap()
}

pub async fn script_result(harness: &dyn Harness) -> ScriptResult {
    let message = tool_result_message(harness).await;
    assert_eq!(message["role"], "toolResult");
    let text: String = message["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["text"].as_str().unwrap_or(""))
        .collect();
    ScriptResult {
        text: HEADER.replace(&text, "").into_owned(),
        is_error: message["isError"] == json!(true),
    }
}

/// The submission draft of a user input.
pub fn input(content: &str) -> pi_durable_rs::harness::types::SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}
