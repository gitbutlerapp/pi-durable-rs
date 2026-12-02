//! Helpers of the ordering tests that drive a Harness: a Harness over [`TestStorage`] with two tasks, `gated`, which
//! completes once the test opens its gate, and `looping`, which commits to its conversation's note until a commit is
//! rejected.

use std::collections::HashMap;
use std::sync::Arc;

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AnyTask, Extension, Harness, HarnessModels, HarnessOptions, ToolRegistration,
};
use pi_durable::session::session::SessionImpl;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationId, ConversationOwnership, DocArgs, NextTaskState, PhaseHandler, Task,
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

/// The gates of `gated` tasks, by task, and a hook every run invocation calls first.
#[derive(Clone, Default)]
pub struct Tasks {
    gates: Arc<Mutex<HashMap<TaskId, Arc<Latch>>>>,
    on_run: Arc<Mutex<Option<OnRun>>>,
}

impl Tasks {
    pub fn gate(&self, id: TaskId) -> Arc<Latch> {
        self.gates.lock().entry(id).or_default().clone()
    }

    pub fn on_run(&self, hook: impl Fn(TaskId, &AbortSignal) + Send + Sync + 'static) {
        *self.on_run.lock() = Some(Arc::new(hook));
    }

    fn started(&self, id: TaskId, signal: &AbortSignal) {
        let hook = self.on_run.lock().clone();
        if let Some(hook) = hook {
            hook(id, signal);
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
fn abort_handler() -> Handler {
    Arc::new(|_task, runtime, context| {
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

fn definition(name: &str, work: Handler) -> JsonTask {
    let mut phases: IndexMap<String, Handler> = IndexMap::new();
    phases.insert("work".to_owned(), work);
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "work" }))),
        phases,
        abort: abort_handler(),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// Completes once its gate opens; ends `aborted` when aborted first.
fn gated(tasks: &Tasks) -> JsonTask {
    let tasks = tasks.clone();
    definition(
        "ordering.gated",
        Arc::new(move |task, runtime, context| {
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
        }),
    )
}

/// Increments the note of its conversation, tagged `run.<task>.<i>`, one commit after another, until a commit is
/// rejected; then waits for its abort.
fn looping(tasks: &Tasks) -> JsonTask {
    let tasks = tasks.clone();
    definition(
        "ordering.looping",
        Arc::new(move |task, runtime, context| {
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
                                    let draft =
                                        tx.doc(&NOTE, DocArgs::owned(conversation), None).await?;
                                    increment(&draft)?;
                                    draft.set("tag", tag.as_str()).map_err(AbortReason::error)?;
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
        }),
    )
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
}

/// Open a Harness over `storage` with the `gated` and `looping` tasks, and resume its scheduler.
pub async fn open(storage: Arc<TestStorage>) -> Opened {
    let tasks = Tasks::default();
    let (gated, looping) = (gated(&tasks), looping(&tasks));
    let registry = create_registry::<ToolRegistration>();
    let mut extension = Extension::new("tasks");
    extension.tasks = Some(Vec::from([
        AnyTask::from(gated.clone()),
        AnyTask::from(looping.clone()),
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
    Opened {
        harness,
        session,
        tasks,
        gated,
        looping,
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
