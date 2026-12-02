//! Helpers of the ordering tests that drive a Harness: a Harness over [`TestStorage`] with three tasks, `gated`, which
//! completes once the test opens its gate, `looping`, which commits to its conversation's note until a commit is
//! rejected, and `waiter`, which waits for the task its input names and then completes; and a Harness over [`TestStorage`] whose conversations answer with the faux provider.

use std::collections::HashMap;
use std::sync::Arc;

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxProviderHandle, FauxResponseStep, RegisterFauxProviderOptions,
    faux_assistant_message, faux_provider, faux_text,
};
use pi_durable::harness::define::define_extension;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, AnyTask, Conversation, ConversationCreateOptions, Extension, Harness,
    HarnessModels, HarnessOptions, ModelRef, OnReport, SubmissionDraft, ToolRegistration,
};
use pi_durable::session::session::SessionImpl;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationId, ConversationOwnership, DocArgs, JoinPolicy, NextTaskState, PhaseHandler, Task,
    TaskDefinition, TaskId, TaskOptions, TaskOutcome, TaskOwnership, Tx,
};
use pi_js::AbortReason;
use pi_js::abort::AbortSignal;
use serde_json::{Value as JsonValue, json};

use crate::support::{Latch, NOTE, TestStorage, commit, ctx, increment};

pub type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Handler = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// Runs once a task's run invocation starts, with the task and its invocation's signal.
pub type OnRun = Arc<dyn Fn(TaskId, &AbortSignal) + Send + Sync>;

/// Runs once a task's abort handler starts.
pub type OnAbort = Arc<dyn Fn(TaskId) + Send + Sync>;

/// The gates of `gated` tasks, by task, a hook every run invocation calls first, and one every abort handler calls
/// first.
#[derive(Clone, Default)]
pub struct Tasks {
    gates: Arc<Mutex<HashMap<TaskId, Arc<Latch>>>>,
    on_run: Arc<Mutex<Option<OnRun>>>,
    on_abort: Arc<Mutex<Option<OnAbort>>>,
    on_resume: Arc<Mutex<Option<OnAbort>>>,
}

impl Tasks {
    pub fn gate(&self, id: TaskId) -> Arc<Latch> {
        self.gates.lock().entry(id).or_default().clone()
    }

    pub fn on_run(&self, hook: impl Fn(TaskId, &AbortSignal) + Send + Sync + 'static) {
        *self.on_run.lock() = Some(Arc::new(hook));
    }

    pub fn on_abort(&self, hook: impl Fn(TaskId) + Send + Sync + 'static) {
        *self.on_abort.lock() = Some(Arc::new(hook));
    }

    /// Runs once a `waiter`'s invocation of its `resume` phase starts, after its wait ended.
    pub fn on_resume(&self, hook: impl Fn(TaskId) + Send + Sync + 'static) {
        *self.on_resume.lock() = Some(Arc::new(hook));
    }

    fn resumed(&self, id: TaskId) {
        let hook = self.on_resume.lock().clone();
        if let Some(hook) = hook {
            hook(id);
        }
    }

    fn started(&self, id: TaskId, signal: &AbortSignal) {
        let hook = self.on_run.lock().clone();
        if let Some(hook) = hook {
            hook(id, signal);
        }
    }

    fn aborting(&self, id: TaskId) {
        let hook = self.on_abort.lock().clone();
        if let Some(hook) = hook {
            hook(id);
        }
    }
}

fn completed() -> NextTaskState {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Completed {
            result: JsonValue::Null,
        },
    }
}

fn aborted() -> NextTaskState {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Aborted {
            reason: None,
            result: None,
        },
    }
}

/// An abort handler that ends the task `aborted`.
fn abort_handler(tasks: &Tasks) -> Handler {
    let tasks = tasks.clone();
    Arc::new(move |task, runtime, context| {
        tasks.aborting(task.id);
        async move {
            runtime
                .commit(
                    Box::new(|_tx, _current| async { Ok(Some(aborted())) }.boxed()),
                    &context,
                    None,
                )
                .await
        }
        .boxed()
    })
}

/// Wait until `signal` aborts, then fail with its reason.
async fn until_aborted(signal: AbortSignal) -> Result<(), AbortReason> {
    signal.wait().await;
    Err(signal
        .reason()
        .unwrap_or_else(|| AbortReason::value("aborted")))
}

fn definition(name: &str, tasks: &Tasks, work: Handler) -> JsonTask {
    let mut phases: IndexMap<String, Handler> = IndexMap::new();
    phases.insert("work".to_owned(), work);
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "work" }))),
        phases,
        abort: abort_handler(tasks),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// Completes once its gate opens; ends `aborted` when aborted first.
fn gated(tasks: &Tasks) -> JsonTask {
    definition(
        "ordering.gated",
        tasks,
        Arc::new({
            let tasks = tasks.clone();
            move |task, runtime, context| {
                let tasks = tasks.clone();
                async move {
                    let signal = runtime.signal();
                    tasks.started(task.id, &signal);
                    let gate = tasks.gate(task.id);
                    tokio::select! {
                        () = gate.wait() => {}
                        result = until_aborted(signal) => return result,
                    }
                    runtime
                        .commit(
                            Box::new(|_tx, _current| async { Ok(Some(completed())) }.boxed()),
                            &context,
                            None,
                        )
                        .await
                }
                .boxed()
            }
        }),
    )
}

/// Increments the note of its conversation, tagged `run.<task>.<i>`, one commit after another, until a commit is
/// rejected; then waits for its abort.
fn looping(tasks: &Tasks) -> JsonTask {
    definition(
        "ordering.looping",
        tasks,
        Arc::new({
            let tasks = tasks.clone();
            move |task, runtime, context| {
                let tasks = tasks.clone();
                async move {
                    let signal = runtime.signal();
                    tasks.started(task.id, &signal);
                    let conversation = task.conversation_id;
                    for i in 0.. {
                        let tag = run_tag(task.id, i);
                        let committed = runtime
                            .commit(
                                Box::new(move |tx, _current| {
                                    async move {
                                        let draft = tx
                                            .doc(&NOTE, DocArgs::owned(conversation), None)
                                            .await?;
                                        increment(&draft)?;
                                        draft
                                            .set("tag", tag.as_str())
                                            .map_err(AbortReason::error)?;
                                        Ok(None)
                                    }
                                    .boxed()
                                }),
                                &context,
                                None,
                            )
                            .await;
                        if committed.is_err() {
                            break;
                        }
                    }
                    until_aborted(signal).await
                }
                .boxed()
            }
        }),
    )
}

/// Waits for the task its input's `on` names, then completes; its `resume` phase calls [`Tasks::on_resume`]'s hook
/// first.
fn waiter(tasks: &Tasks) -> JsonTask {
    let mut phases: IndexMap<String, Handler> = IndexMap::new();
    phases.insert(
        "work".to_owned(),
        Arc::new(|task, runtime, context| {
            async move {
                let on: TaskId =
                    serde_json::from_value(task.input["on"].clone()).expect("a task to wait for");
                runtime
                    .commit(
                        Box::new(move |_tx, _current| {
                            async move {
                                Ok(Some(NextTaskState::Waiting {
                                    checkpoint: json!({ "phase": "resume" }),
                                    on: vec![on],
                                    policy: JoinPolicy::AllSettled,
                                }))
                            }
                            .boxed()
                        }),
                        &context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    let resumed = tasks.clone();
    phases.insert(
        "resume".to_owned(),
        Arc::new(move |task, runtime, context| {
            resumed.resumed(task.id);
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| async { Ok(Some(completed())) }.boxed()),
                        &context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    define_task(TaskDefinition {
        name: "ordering.waiter".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "work" }))),
        phases,
        abort: abort_handler(tasks),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// The tag of the `i`th commit of `task`'s run invocation.
pub fn run_tag(task: TaskId, i: usize) -> String {
    format!("run.{task}.{i}")
}

/// What [`open`] opened.
pub struct Opened {
    pub harness: Arc<dyn Harness>,
    pub session: Arc<SessionImpl>,
    pub tasks: Tasks,
    pub gated: JsonTask,
    pub looping: JsonTask,
    pub waiter: JsonTask,
}

/// Open a Harness over `storage` with the `gated` and `looping` tasks, and resume its scheduler.
pub async fn open(storage: Arc<TestStorage>) -> Opened {
    open_reporting(storage, Arc::new(|_| Ok(()))).await
}

/// [`open`] with `on_report` as `HarnessOptions.onReport`.
pub async fn open_reporting(storage: Arc<TestStorage>, on_report: OnReport) -> Opened {
    let tasks = Tasks::default();
    let (gated, looping, waiter) = (gated(&tasks), looping(&tasks), waiter(&tasks));
    let registry = create_registry::<ToolRegistration>();
    let mut extension = Extension::new("tasks");
    extension.tasks = Some(Vec::from([
        AnyTask::from(gated.clone()),
        AnyTask::from(looping.clone()),
        AnyTask::from(waiter.clone()),
    ]));
    registry
        .install(Arc::new(define_extension(extension)))
        .expect("the extension installs");
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry,
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: Some(on_report),
            read_only: None,
        },
        &ctx(),
    )
    .await
    .expect("the Harness opens");
    harness.resume().expect("the scheduler resumes");
    let session = harness_impl(&*harness)
        .expect("a HarnessImpl")
        .session()
        .clone();
    Opened {
        harness,
        session,
        tasks,
        gated,
        looping,
        waiter,
    }
}

/// Create `count` ownerless conversations, each with its note and a `task` in it, in one commit.
pub async fn tasks_in_conversations(
    session: &SessionImpl,
    task: &JsonTask,
    count: usize,
) -> Vec<(ConversationId, TaskId)> {
    let task = task.clone();
    commit(session, None, move |tx| {
        async move {
            let mut created = Vec::new();
            for _ in 0..count {
                let conversation = tx
                    .create_conversation(ConversationOwnership::Ownerless)
                    .await?
                    .id;
                increment(&tx.doc(&NOTE, DocArgs::owned(conversation), None).await?)?;
                let mut options = TaskOptions::new(TaskOwnership::Conversation);
                options.conversation_id = Some(conversation);
                let id = Tx::create_task(tx, &task, JsonValue::Null, options).await?;
                created.push((conversation, id));
            }
            Ok(created)
        }
        .boxed()
    })
    .await
    .expect("the tasks are created")
}

/// What [`open_chat`] opened.
pub struct OpenedChat {
    pub harness: Arc<dyn Harness>,
    pub session: Arc<SessionImpl>,
    pub faux: FauxProviderHandle,
}

/// Open a Harness over `storage` whose models hold the faux provider, and resume its scheduler.
pub async fn open_chat(storage: Arc<TestStorage>) -> OpenedChat {
    let faux = faux_provider(RegisterFauxProviderOptions::default());
    let models = create_models(None);
    models.set_provider(faux.provider.clone());
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(models),
            identity: None,
            registry: create_registry::<ToolRegistration>(),
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: Some(Arc::new(|_| Ok(()))),
            read_only: None,
        },
        &ctx(),
    )
    .await
    .expect("the Harness opens");
    harness.resume().expect("the scheduler resumes");
    let session = harness_impl(&*harness)
        .expect("a HarnessImpl")
        .session()
        .clone();
    OpenedChat {
        harness,
        session,
        faux,
    }
}

/// Create `count` ownerless conversations configured with the faux model.
pub async fn chats(harness: &Arc<dyn Harness>, count: usize) -> Vec<Arc<dyn Conversation>> {
    let mut created = Vec::new();
    for _ in 0..count {
        let options = ConversationCreateOptions {
            ownership: ConversationOwnership::Ownerless,
            agent: Some(AgentChange {
                model: Some(Some(ModelRef {
                    provider: "faux".to_owned(),
                    model_id: "faux-1".to_owned(),
                })),
                ..AgentChange::default()
            }),
            init: None,
        };
        created.push(
            harness
                .create_conversation(options, &ctx())
                .await
                .expect("the conversation is created"),
        );
    }
    created
}

/// A faux answer `done`.
pub fn done() -> FauxResponseStep {
    faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
}

/// A user input `content`.
pub fn input(content: &str) -> SubmissionDraft {
    serde_json::from_value(json!({ "type": "input", "content": content })).expect("an input draft")
}
