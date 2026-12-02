//! Port of packages/durable/test/harness-inspect.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//! - `toEqual` on an inspection state matches the `TaskInspectionState` variant and its fields; a blocked state's
//!   error is compared by its message.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::providers::faux::RegisterFauxProviderOptions;
use pi_durable::harness::scheduler::BlockedReason;
use pi_durable::harness::types::{
    AnyTask, CommitValue, Conversation, ConversationCreateOptions, Scheduling, SubmissionDraft,
    TaskInspection, TaskInspectionState, downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    ConversationOwnership, JoinPolicy, NextTaskState, PhaseHandler, Task, TaskDefinition, TaskId,
    TaskMigration, TaskOptions, TaskOwnership, Tx,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::chat_support::{OpenChatOptions, chat_setup, open_chat, unanswered, wait_for};
use crate::session_support::{context, message, plain_error};
use crate::task_support::{OpenTasksOptions, Promise, completed, deferred, eventually, open_tasks};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// The options of [`task`].
#[derive(Default)]
struct TaskOpts {
    gate: Option<Promise<()>>,
    migrate: Option<Arc<dyn Fn() -> Result<(), AbortReason> + Send + Sync>>,
}

/// A one-phase task that completes once `gate` resolves; `migrate` runs when an older stored version migrates.
fn task(name: &str, version: u32, options: TaskOpts) -> JsonTask {
    let gate = options.gate;
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "run".to_owned(),
        Arc::new(move |_task, runtime, ctx| {
            let gate = gate.clone();
            async move {
                if let Some(gate) = gate {
                    gate.await?;
                }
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
        name: name.to_owned(),
        version,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: options.migrate.map(|migrate| {
            Arc::new(move |_input, _checkpoint, _from| {
                migrate()?;
                Ok(TaskMigration {
                    input: JsonValue::Null,
                    checkpoint: json!({ "phase": "run" }),
                })
            }) as pi_durable::types::TaskMigrate<JsonValue, JsonValue>
        }),
        hooks: None,
    })
    .expect("a valid task")
}

fn state_of(tasks: &[TaskInspection], id: TaskId) -> Option<&TaskInspectionState> {
    tasks
        .iter()
        .find(|entry| entry.record.id == id)
        .map(|entry| &entry.state)
}

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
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

fn conversation_task() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `state.kind`.
fn kind_of(state: &TaskInspectionState) -> &'static str {
    match state {
        TaskInspectionState::Running => "running",
        TaskInspectionState::Pending { .. } => "pending",
        TaskInspectionState::Waiting { .. } => "waiting",
        TaskInspectionState::Sleeping { .. } => "sleeping",
        TaskInspectionState::Completing => "completing",
        TaskInspectionState::Blocked { .. } => "blocked",
    }
}

#[track_caller]
fn assert_pending(state: Option<&TaskInspectionState>, migrates: bool) {
    match state {
        Some(TaskInspectionState::Pending { migrates: actual }) => assert_eq!(*actual, migrates),
        other => panic!("expected pending, got {other:?}"),
    }
}

#[track_caller]
fn assert_blocked(state: Option<&TaskInspectionState>, reason: BlockedReason, error: Option<&str>) {
    match state {
        Some(TaskInspectionState::Blocked {
            reason: actual,
            error: actual_error,
        }) => {
            assert_eq!(*actual, reason);
            assert_eq!(actual_error.as_ref().map(message).as_deref(), error);
        }
        other => panic!("expected blocked, got {other:?}"),
    }
}

mod harness_inspect {
    use super::*;

    #[derive(Clone, Copy)]
    struct Ids {
        gate: TaskId,
        dependent: TaskId,
        migrating: TaskId,
        no_migration: TaskId,
        failing: TaskId,
        too_old: TaskId,
        missing: TaskId,
    }

    #[tokio::test]
    async fn derives_every_live_task_s_state_without_running_task_code() {
        let gate = deferred::<()>();
        let gate_task = task(
            "test.gate",
            1,
            TaskOpts {
                gate: Some(gate.promise.clone()),
                migrate: None,
            },
        );
        let gate_id: Arc<Mutex<Option<TaskId>>> = Arc::default();
        let dependent = {
            let gate_id = gate_id.clone();
            let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
                IndexMap::new();
            phases.insert(
                "wait".to_owned(),
                Arc::new(move |_task, runtime, ctx| {
                    let on = gate_id.lock().expect("the gate's ID");
                    async move {
                        runtime
                            .commit(
                                Box::new(move |_tx, _current| {
                                    async move {
                                        Ok(Some(NextTaskState::Waiting {
                                            checkpoint: json!({ "phase": "done" }),
                                            on: vec![on],
                                            policy: JoinPolicy::AllSettled,
                                        }))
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
            phases.insert(
                "done".to_owned(),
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
                name: "test.dependent".to_owned(),
                version: 1,
                initial: Arc::new(|_| Ok(json!({ "phase": "wait" }))),
                phases,
                abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
                migrate: None,
                hooks: None,
            })
            .unwrap()
        };
        let migrations = Arc::new(AtomicUsize::new(0));
        let counted = migrations.clone();
        let registered = vec![
            AnyTask::new(gate_task.clone()),
            AnyTask::new(dependent.clone()),
            AnyTask::new(task(
                "test.migrating",
                2,
                TaskOpts {
                    gate: None,
                    migrate: Some(Arc::new(move || {
                        counted.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })),
                },
            )),
            AnyTask::new(task("test.no-migration", 2, TaskOpts::default())),
            AnyTask::new(task(
                "test.failing",
                2,
                TaskOpts {
                    gate: None,
                    migrate: Some(Arc::new(|| Err(plain_error("cannot migrate")))),
                },
            )),
            AnyTask::new(task("test.too-old", 1, TaskOpts::default())),
        ];
        let opened = open_tasks(
            Arc::new(MemoryStorage::new()),
            registered,
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let harness = opened.harness;
        let root = harness.root(&context(), None).await.unwrap();
        let kept_gate_id = gate_id.clone();
        let ids = commit(root.as_ref(), move |tx| {
            async move {
                let gate = tx
                    .create_task(&gate_task, JsonValue::Null, conversation_task())
                    .await?;
                *kept_gate_id.lock() = Some(gate);
                Ok(Ids {
                    gate,
                    dependent: tx
                        .create_task(&dependent, JsonValue::Null, conversation_task())
                        .await?,
                    // Stored by definitions other than the registered ones.
                    migrating: tx
                        .create_task(
                            &task("test.migrating", 1, TaskOpts::default()),
                            JsonValue::Null,
                            conversation_task(),
                        )
                        .await?,
                    no_migration: tx
                        .create_task(
                            &task("test.no-migration", 1, TaskOpts::default()),
                            JsonValue::Null,
                            conversation_task(),
                        )
                        .await?,
                    failing: tx
                        .create_task(
                            &task("test.failing", 1, TaskOpts::default()),
                            JsonValue::Null,
                            conversation_task(),
                        )
                        .await?,
                    too_old: tx
                        .create_task(
                            &task("test.too-old", 2, TaskOpts::default()),
                            JsonValue::Null,
                            conversation_task(),
                        )
                        .await?,
                    missing: tx
                        .create_task(
                            &task("test.missing", 1, TaskOpts::default()),
                            JsonValue::Null,
                            conversation_task(),
                        )
                        .await?,
                })
            }
            .boxed()
        })
        .await
        .unwrap();

        let paused = harness.inspect(&context()).await.unwrap();
        assert_eq!(paused.scheduling, Scheduling::Paused);
        assert_eq!(
            paused
                .tasks
                .iter()
                .map(|entry| entry.record.id)
                .collect::<Vec<_>>(),
            [
                ids.gate,
                ids.dependent,
                ids.migrating,
                ids.no_migration,
                ids.failing,
                ids.too_old,
                ids.missing
            ]
        );
        assert_pending(state_of(&paused.tasks, ids.gate), false);
        assert_pending(state_of(&paused.tasks, ids.dependent), false);
        assert_pending(state_of(&paused.tasks, ids.migrating), true);
        // A migration that was never tried is not run to find out.
        assert_pending(state_of(&paused.tasks, ids.failing), true);
        assert_blocked(
            state_of(&paused.tasks, ids.no_migration),
            BlockedReason::MigrationFailed,
            Some("Task test.no-migration version 2 has no migration from 1"),
        );
        assert_blocked(
            state_of(&paused.tasks, ids.too_old),
            BlockedReason::TaskTooOld,
            None,
        );
        assert_blocked(
            state_of(&paused.tasks, ids.missing),
            BlockedReason::MissingTask,
            None,
        );
        assert_eq!(migrations.load(Ordering::SeqCst), 0);
        assert_eq!(
            harness.inspect(&context()).await.unwrap().scheduling,
            Scheduling::Paused
        );

        harness.resume().unwrap();
        eventually(|| migrations.load(Ordering::SeqCst) == 1).await;
        harness
            .wait_for_task(ids.migrating, &context())
            .await
            .unwrap();
        let running = Arc::new(Mutex::new(harness.inspect(&context()).await.unwrap()));
        {
            let harness = harness.clone();
            let running = running.clone();
            wait_for(
                move || {
                    let harness = harness.clone();
                    let running = running.clone();
                    async move {
                        let inspection = harness.inspect(&context()).await.unwrap();
                        let ready = matches!(
                            state_of(&inspection.tasks, ids.gate),
                            Some(TaskInspectionState::Running)
                        ) && matches!(
                            state_of(&inspection.tasks, ids.dependent),
                            Some(TaskInspectionState::Waiting { .. })
                        );
                        *running.lock() = inspection;
                        ready
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        let running = running.lock().clone();
        match state_of(&running.tasks, ids.dependent) {
            Some(TaskInspectionState::Waiting { on }) => assert_eq!(*on, [ids.gate]),
            other => panic!("expected waiting, got {other:?}"),
        }
        assert_eq!(running.scheduling, Scheduling::Running);
        assert!(matches!(
            state_of(&running.tasks, ids.gate),
            Some(TaskInspectionState::Running)
        ));
        assert!(state_of(&running.tasks, ids.migrating).is_none());
        assert_blocked(
            state_of(&running.tasks, ids.failing),
            BlockedReason::MigrationFailed,
            Some("cannot migrate"),
        );

        gate.resolve(());
        harness
            .wait_for_task(ids.dependent, &context())
            .await
            .unwrap();
        let settled = harness.inspect(&context()).await.unwrap();
        assert_eq!(
            settled
                .tasks
                .iter()
                .map(|entry| entry.record.id)
                .collect::<Vec<_>>(),
            [ids.no_migration, ids.failing, ids.too_old, ids.missing]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn lists_unsettled_submissions() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        let (harness, root) = (opened.harness, opened.root);
        let other = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: None,
                    init: None,
                },
                &context(),
            )
            .await
            .unwrap();
        let draft = |value: serde_json::Value| -> SubmissionDraft {
            serde_json::from_value(value).expect("a submission draft")
        };
        other
            .submit(
                draft(json!({ "type": "write", "entry": { "kind": "note" } })),
                &context(),
            )
            .await
            .unwrap();
        let input = root
            .submit(
                draft(json!({ "type": "input", "content": "hi" })),
                &context(),
            )
            .await
            .unwrap();
        busy.reached.await.unwrap();

        let inspection = harness.inspect(&context()).await.unwrap();
        assert_eq!(
            inspection.submissions,
            [input.status(&context()).await.unwrap()]
        );
        assert_eq!(
            inspection
                .tasks
                .iter()
                .map(|entry| (entry.record.kind.clone(), kind_of(&entry.state)))
                .collect::<Vec<_>>(),
            [("pi.generation".to_owned(), "running")]
        );
        harness.close(&context()).await.unwrap();
    }
}
