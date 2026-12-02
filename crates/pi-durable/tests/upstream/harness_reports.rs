//! Port of packages/durable/test/harness-reports.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); report infos are compared as their JSON.
//! - `eventually()` polls in real time (`waitFor`), since the Harness core runs on its own runtime, which a flush of
//!   the test runtime does not wait for.
//! - `({ ...tool, name: "renamed" })` in the wrapper is a clone of the registration with the new name.

use std::sync::Arc;

use chord::context::Context;
use chord::json::JsonValue;
use chord::watch::WatchEnd;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, RegisterFauxProviderOptions, faux_assistant_message,
};
use pi_durable::harness::define::{define_extension, define_tool, hook, section, wrap_tool};
use pi_durable::harness::generation::GENERATION_TASK;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, AnyTask, CommitValue, Conversation, EnvBuilder, Extension, GenerationHooks,
    Harness, HarnessModels, HarnessOptions, ModelRef, OnWake, Registry, RootOptions,
    SubmissionDraft, ToolRegistration, ToolReturn,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitObserver, CommitPublication, ConversationOwnership, PhaseHandler, SetTimer, Storage,
    Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, Tx,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::chat_support::{chat_setup, wait_for};
use crate::harness_inbox::json_of;
use crate::session_support::{
    ControlledStorage, assert_match_object, context, message, plain_error,
};
use crate::task_support::{completed, deferred};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;
type Phase = PhaseHandler<JsonValue, JsonValue, JsonValue, ()>;

/// A report's message and info, as JSON.
#[derive(Debug, Clone)]
struct Report {
    message: String,
    info: JsonValue,
}

type Reports = Arc<Mutex<Vec<Report>>>;

fn on_report(reports: &Reports) -> pi_durable::harness::types::OnReport {
    let reports = reports.clone();
    Arc::new(move |report| {
        reports.lock().push(Report {
            message: message(&report.error),
            info: json_of(&report.info),
        });
        Ok(())
    })
}

#[derive(Default)]
struct OpenOptions {
    storage: Option<Arc<dyn Storage>>,
    on_wake: Option<OnWake>,
    set_timer: Option<SetTimer>,
}

struct Opened {
    harness: Arc<dyn Harness>,
    registry: Arc<dyn Registry>,
    reports: Reports,
}

/// Open a Harness with `tasks` installed that collects every report's message and info.
async fn open(tasks: Vec<AnyTask>, options: OpenOptions) -> Opened {
    let registry = create_registry::<ToolRegistration>();
    let mut extension = Extension::new("test");
    extension.tasks = Some(tasks);
    registry
        .install(Arc::new(define_extension(extension)))
        .unwrap();
    let reports: Reports = Arc::default();
    let harness = <dyn Harness>::open(
        options
            .storage
            .unwrap_or_else(|| Arc::new(MemoryStorage::new())),
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry: registry.clone(),
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: options.set_timer,
            on_wake: options.on_wake,
            on_report: Some(on_report(&reports)),
            read_only: None,
        },
        &context(),
    )
    .await
    .unwrap();
    Opened {
        harness,
        registry,
        reports,
    }
}

fn phases(entries: Vec<(&str, Phase)>) -> IndexMap<String, Phase> {
    entries
        .into_iter()
        .map(|(name, handler)| (name.to_owned(), handler))
        .collect()
}

fn define(
    name: &str,
    phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>>,
) -> JsonTask {
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _ctx| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// `{ ownership: { kind: "conversation" } }`.
fn own_conversation() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// `root.commit((tx) => tx.createTask(task, null, { ownership: { kind: "conversation" } }))`.
async fn create(root: &dyn Conversation, task: &JsonTask) -> TaskId {
    let task = task.clone();
    let value = root
        .commit(
            Box::new(move |tx: &dyn Tx| {
                async move {
                    let id = tx
                        .create_task(&task, JsonValue::Null, own_conversation())
                        .await?;
                    Ok(Box::new(id) as CommitValue)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap();
    pi_durable::harness::types::downcast_commit::<TaskId>(value).expect("a task ID")
}

/// Poll `check` in real time until it holds.
fn eventually(
    reports: &Reports,
    check: impl Fn(&[Report]) -> bool + Send + Sync + 'static,
) -> impl std::future::Future<Output = ()> {
    let reports = reports.clone();
    wait_for(
        move || -> BoxFuture<'static, bool> {
            let holds = check(&reports.lock());
            async move { holds }.boxed()
        },
        None,
    )
}

fn info_of(reports: &Reports, text: &str) -> Option<JsonValue> {
    reports
        .lock()
        .iter()
        .find(|report| report.message == text)
        .map(|report| report.info.clone())
}

/// A commit observer whose `advance` throws.
struct Throwing;

impl CommitObserver for Throwing {
    fn advance(
        &self,
        _publication: &CommitPublication,
        _context: &Context,
    ) -> pi_durable::types::ObserverAdvance {
        Err(plain_error("listener"))
    }

    fn end(&self, _end: WatchEnd) -> Result<(), AbortReason> {
        Ok(())
    }
}

mod reports {
    use super::*;

    #[tokio::test]
    async fn say_which_task_reported_a_failure_or_faulted() {
        let faulty = define(
            "test.faulty",
            phases(vec![(
                "run",
                Arc::new(|_task, runtime, _ctx| {
                    async move {
                        runtime.report(plain_error("noted"), None)?;
                        Err(plain_error("broken"))
                    }
                    .boxed()
                }),
            )]),
        );
        let Opened {
            harness, reports, ..
        } = open(vec![AnyTask::from(faulty.clone())], OpenOptions::default()).await;
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &faulty).await;
        harness.resume().unwrap();
        let settled = harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(json_of(&settled.state)["outcome"]["status"], "faulted");
        eventually(&reports, |reports| reports.len() == 2).await;
        // The task's own failures name the extension that installed it.
        let task = json!({ "id": id, "kind": "test.faulty", "conversationId": root.id() });
        let found: Vec<(String, JsonValue)> = reports
            .lock()
            .iter()
            .map(|report| (report.message.clone(), report.info.clone()))
            .collect();
        assert_eq!(
            found,
            [
                (
                    "noted".to_owned(),
                    json!({ "kind": "task_error", "task": task, "extension": "test" }),
                ),
                (
                    "broken".to_owned(),
                    json!({ "kind": "task_faulted", "task": task, "extension": "test", "reason": "threw" }),
                ),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn name_the_extension_whose_definition_ran_also_after_another_one_replaced_it() {
        let gate = deferred::<()>();
        let started = deferred::<()>();
        let definition = |name: &'static str| {
            let (gate, started) = (gate.clone(), started.clone());
            define(
                "test.replaced",
                phases(vec![(
                    "run",
                    Arc::new(move |_task, _runtime, _ctx| {
                        let (gate, started) = (gate.promise.clone(), started.clone());
                        async move {
                            started.resolve(());
                            gate.await?;
                            Err(plain_error(&format!("broken in {name}")))
                        }
                        .boxed()
                    }),
                )]),
            )
        };
        let old_task = definition("old");
        let Opened {
            harness,
            registry,
            reports,
        } = open(Vec::new(), OpenOptions::default()).await;
        let mut old = Extension::new("old-extension");
        old.tasks = Some(vec![AnyTask::from(old_task.clone())]);
        let old = Arc::new(define_extension(old));
        registry.install(old.clone()).unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let id = create(root.as_ref(), &old_task).await;
        harness.resume().unwrap();
        started.promise.clone().await.unwrap();
        registry.uninstall(&old);
        let mut replacement = Extension::new("new-extension");
        replacement.tasks = Some(vec![AnyTask::from(definition("new"))]);
        registry
            .install(Arc::new(define_extension(replacement)))
            .unwrap();
        gate.resolve(());
        harness.wait_for_task(id, &context()).await.unwrap();
        let faulted = |report: &Report| report.info["kind"] == "task_faulted";
        eventually(&reports, move |reports| reports.iter().any(faulted)).await;
        let report = reports
            .lock()
            .iter()
            .find(|report| faulted(report))
            .cloned()
            .unwrap();
        assert_eq!(report.message, "broken in old");
        assert_match_object(&report.info, &json!({ "extension": "old-extension" }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn name_the_extension_of_a_failing_section_or_hook_and_tell_them_from_a_failing_environment_builder()
     {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        setup.faux.set_responses(vec![
            faux_assistant_message("answer", FauxAssistantMessageOptions::default()).into(),
        ]);
        let mut sections = Extension::new("sections");
        sections.sections = Some(vec![section(
            "broken",
            Arc::new(|_, _| async { Err(plain_error("section")) }.boxed()),
            None,
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(sections)))
            .unwrap();
        let mut hooks = Extension::new("hooks");
        hooks.hooks = Some(vec![hook(
            &*GENERATION_TASK,
            GenerationHooks {
                after_response: Some(Arc::new(|_, _, _| {
                    async { Err(plain_error("hook")) }.boxed()
                })),
                ..GenerationHooks::default()
            },
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(hooks)))
            .unwrap();
        let reports: Reports = Arc::default();
        let env: EnvBuilder = Arc::new(|_, _| async { Err(plain_error("env")) }.boxed());
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(setup.models.clone()),
                identity: None,
                registry: setup.registry.clone(),
                settings: None,
                env: Some(env),
                conversation_created: None,
                now: None,
                set_timer: None,
                on_wake: None,
                on_report: Some(on_report(&reports)),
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
                        model: Some(Some(ModelRef {
                            provider: "faux".to_owned(),
                            model_id: "faux-1".to_owned(),
                        })),
                        ..AgentChange::default()
                    }),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let input: SubmissionDraft =
            serde_json::from_value(json!({ "type": "input", "content": "hi" })).unwrap();
        root.submit(input, &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let generation = json!({ "kind": "pi.generation", "conversationId": root.id() });
        assert_match_object(
            &info_of(&reports, "env").expect("the env report"),
            &json!({ "kind": "host_error", "callback": "env", "task": generation }),
        );
        assert_match_object(
            &info_of(&reports, "section").expect("the section report"),
            &json!({ "kind": "extension_error", "extension": "sections", "task": generation }),
        );
        assert_match_object(
            &info_of(&reports, "hook").expect("the hook report"),
            &json!({ "kind": "extension_error", "extension": "hooks", "task": generation }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn tell_extension_listener_wake_and_timer_failures_from_a_failed_session() {
        let sleeper = define(
            "test.sleeper",
            phases(vec![
                (
                    "run",
                    Arc::new(|_task, runtime, ctx| {
                        async move {
                            // The host's setTimer throws: reported, and armed with setTimeout instead.
                            let _disarm = runtime.set_timer(Box::new(|| {}), 10.0);
                            let until = runtime.now()? + 60_000.0;
                            runtime
                                .sleep_until(until, json!({ "phase": "done" }), &ctx)
                                .await
                        }
                        .boxed()
                    }),
                ),
                (
                    "done",
                    Arc::new(|_task, runtime, ctx| {
                        runtime.commit(
                            Box::new(|_tx, _task| {
                                async {
                                    Ok(Some(completed::<JsonValue, JsonValue>(JsonValue::Null)))
                                }
                                .boxed()
                            }),
                            &ctx,
                            None,
                        )
                    }),
                ),
            ]),
        );
        let storage = Arc::new(ControlledStorage::new());
        let Opened {
            harness,
            registry,
            reports,
        } = open(
            vec![AnyTask::from(sleeper.clone())],
            OpenOptions {
                storage: Some(storage.clone()),
                on_wake: Some(Arc::new(|_| Err(plain_error("alarm")))),
                set_timer: Some(Arc::new(|_, _, _| Err(plain_error("no timers")))),
            },
        )
        .await;
        let echo = define_tool(ToolRegistration {
            name: "echo".to_owned(),
            description: "echo".to_owned(),
            parameters: obj(Vec::<(String, Property)>::new()).into_value(),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|_args, _api, _call_context| {
                async { Ok(ToolReturn::Result(Default::default())) }.boxed()
            }),
            cancel: None,
        });
        let mut tools = Extension::new("tools");
        tools.tools = Some(vec![echo.clone()]);
        registry.install(Arc::new(define_extension(tools))).unwrap();
        let mut wraps = Extension::new("wraps");
        wraps.wraps = Some(vec![wrap_tool(&echo, |tool: ToolRegistration| {
            let mut renamed = tool.clone();
            renamed.name = "renamed".to_owned();
            Ok(renamed)
        })]);
        registry.install(Arc::new(define_extension(wraps))).unwrap();
        // Upstream drops the unsubscribe function: the observer stays until the Session ends.
        let _observation = harness.observe_commits(Arc::new(Throwing));
        let root = harness.root(&context(), None).await.unwrap();
        root.agent(&context()).await.unwrap();
        create(root.as_ref(), &sleeper).await;
        harness.resume().unwrap();
        eventually(&reports, |reports| {
            ["alarm", "no timers"]
                .iter()
                .all(|text| reports.iter().any(|report| report.message == *text))
        })
        .await;
        assert_eq!(
            info_of(&reports, "Wrapper renamed echo to renamed"),
            Some(
                json!({ "kind": "extension_error", "conversationId": root.id(), "extension": "wraps" })
            )
        );
        assert_eq!(
            info_of(&reports, "listener"),
            Some(json!({ "kind": "listener_error" }))
        );
        assert_eq!(
            info_of(&reports, "alarm"),
            Some(json!({ "kind": "host_error", "callback": "onWake" }))
        );
        assert_eq!(
            info_of(&reports, "no timers"),
            Some(json!({ "kind": "host_error", "callback": "setTimer" }))
        );

        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure);
        let _ = root
            .commit(
                Box::new(|tx: &dyn Tx| {
                    async move {
                        tx.create_conversation(ConversationOwnership::Ownerless)
                            .await?;
                        Ok(Box::new(()) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await;
        harness.closed().await;
        assert_eq!(
            info_of(&reports, "disk gone"),
            Some(json!({ "kind": "storage_failed" }))
        );
    }
}
