//! Port of packages/durable/test/harness-registry-reader.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Chord's hosts, facets, registries and local objects (packages/chord/src/host/, registries/, objects/) are out of
//!   scope (PLAN section 2). [`ExtensionsRegistry`] is the minimum of a Chord registry these cases need, after
//!   packages/chord/src/registries/registry.ts: a table of contributions by plugin, composed into Durable's snapshot
//!   with p3's `compose`, whose observers are called synchronously inside the batch that composed, where a Chord call
//!   is refused with `reentrant`. `Plugin` is the extension it contributes and replaces with `install()`.
//! - The last case follows the Durable side of slice 8 §5, S1, without a Chord host: a follower of a Harness's root
//!   conversation (`observeConversation`) ends failed with "session closed" when that Harness's Session closes, and
//!   a follower of the next Harness sees only that Harness's entries. Chord's object failure, `retryOn` and `retry()`
//!   are not ported.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use chord::context::{BACKGROUND_CONTEXT, Context};
use chord::json::JsonValue;
use chord::watch::{NativeWatchCall, WatchCall, WatchEnd};
use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::registry_reader::{
    NativeObservation, NativeObserver, RegistryValue, registry_reader,
};
use pi_durable::harness::types::{
    AnyTask, CommitValue, Extension, Harness, HarnessModels, HarnessOptions, RegistrySnapshot,
    SubmissionDraft, ToolRegistration, downcast_commit,
};
use pi_durable::harness::view::ConversationView;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    Observer, PhaseHandler, ROOT_CONVERSATION_ID, Task, TaskDefinition, TaskId, TaskOptions,
    TaskOutcome, TaskOwnership,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::message;
use crate::task_support::completed;

type Snapshot = Arc<dyn RegistrySnapshot<ToolRegistration>>;

/// Observers of the registry value by observation ID.
type Observers = Arc<Mutex<Vec<(usize, Arc<dyn NativeObserver<Snapshot>>)>>>;

fn context() -> Context {
    BACKGROUND_CONTEXT.clone()
}

/// A conflict `compose` reports.
#[derive(Debug, Clone)]
struct Conflict {
    message: String,
    plugins: Vec<String>,
}

/// p3's pattern: the extensions registry composes Durable's snapshot, leaving out an extension Durable refuses.
fn compose(table: &IndexMap<String, Arc<Extension>>, report: &mut dyn FnMut(Conflict)) -> Snapshot {
    let registry = create_registry::<ToolRegistration>();
    for (plugin, value) in table {
        if let Err(error) = registry.install(value.clone()) {
            report(Conflict {
                message: message(&error),
                plugins: vec![plugin.clone()],
            });
        }
    }
    registry.snapshot()
}

/// The minimum of Chord's `defineRegistry<Extension, RegistrySnapshot>("app.harness.extensions")` with its
/// contributions (packages/chord/src/registries/registry.ts).
struct ExtensionsRegistry {
    table: Mutex<IndexMap<String, Arc<Extension>>>,
    value: Mutex<Snapshot>,
    observers: Observers,
    next_observer: Mutex<usize>,
    /// Set while observers run: the batch that composed.
    in_batch: AtomicBool,
    conflicts: Mutex<Vec<Conflict>>,
}

impl ExtensionsRegistry {
    fn new() -> Arc<Self> {
        let table = IndexMap::new();
        let value = compose(&table, &mut |_| {});
        Arc::new(Self {
            table: Mutex::new(table),
            value: Mutex::new(value),
            observers: Arc::default(),
            next_observer: Mutex::new(0),
            in_batch: AtomicBool::new(false),
            conflicts: Mutex::default(),
        })
    }

    /// `self.contribute(Extensions, extension)` and `extension.set(...)`: the plugin's contribution, composed at once.
    fn contribute(&self, plugin: &str, extension: Extension) {
        self.table
            .lock()
            .insert(plugin.to_owned(), Arc::new(define_extension(extension)));
        let table = self.table.lock().clone();
        let mut conflicts = Vec::new();
        let composed = compose(&table, &mut |conflict| conflicts.push(conflict));
        self.conflicts.lock().extend(conflicts);
        *self.value.lock() = composed.clone();
        let observers: Vec<_> = self
            .observers
            .lock()
            .iter()
            .map(|(_, observer)| observer.clone())
            .collect();
        self.in_batch.store(true, Ordering::SeqCst);
        for observer in observers {
            observer.advance(
                NativeWatchCall::Value {
                    value: composed.clone(),
                },
                &context(),
            );
        }
        self.in_batch.store(false, Ordering::SeqCst);
    }

    /// A Chord call: refused inside the batch that composed.
    fn check_call(&self) -> Result<(), &'static str> {
        if self.in_batch.load(Ordering::SeqCst) {
            Err("reentrant")
        } else {
            Ok(())
        }
    }
}

impl RegistryValue<Snapshot> for ExtensionsRegistry {
    fn value(&self) -> Snapshot {
        self.value.lock().clone()
    }

    fn observe(
        &self,
        observer: Arc<dyn NativeObserver<Snapshot>>,
        _context: &Context,
    ) -> NativeObservation<Snapshot> {
        let id = {
            let mut next = self.next_observer.lock();
            *next += 1;
            *next
        };
        self.observers.lock().push((id, observer));
        let observers = self.observers.clone();
        NativeObservation {
            value: self.value(),
            detach: Arc::new(move || observers.lock().retain(|(each, _)| *each != id)),
        }
    }
}

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// `app.done`: completes with null.
fn done_task() -> JsonTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert(
        "run".to_owned(),
        Arc::new(|_task, runtime, task_context| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                        }),
                        &task_context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    define_task(TaskDefinition {
        name: "app.done".to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .unwrap()
}

/// `Plugin`: contributes the extension `app.plugin`, and replaces it with one holding `app.done` on `install()`.
fn serve(done: &AnyTask) -> (Arc<ExtensionsRegistry>, impl Fn() + use<>) {
    let registry = ExtensionsRegistry::new();
    registry.contribute("@app/core", Extension::new("app.plugin"));
    let kept = registry.clone();
    let done = done.clone();
    let install = move || {
        let mut extension = Extension::new("app.plugin");
        extension.tasks = Some(vec![done.clone()]);
        kept.contribute("@app/core", extension);
    };
    (registry, install)
}

mod registryreader {
    use super::*;

    #[tokio::test]
    async fn reads_the_composed_snapshot_a_listener_is_called_synchronously_inside_the_batch_that_composed()
     {
        let done = AnyTask::new(done_task());
        let (value, install) = serve(&done);
        let reader = registry_reader::<ToolRegistration>(value.clone(), &context());
        assert!(
            reader
                .snapshot()
                .extension("app.plugin")
                .unwrap()
                .tasks
                .is_none()
        );
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let unsubscribe = {
            let calls = calls.clone();
            let value = value.clone();
            reader.subscribe(Arc::new(move || {
                // Inside Chord's batch: a Chord call here is refused, so a listener only wakes its scheduler.
                match value.check_call() {
                    Ok(()) => calls.lock().push("outside".to_owned()),
                    Err(reason) => calls.lock().push(reason.to_owned()),
                }
            }))
        };
        install();
        assert_eq!(*calls.lock(), ["reentrant"]);
        assert!(reader.snapshot().task("app.done").unwrap().same(&done));
        unsubscribe();
        assert!(value.conflicts.lock().is_empty());
    }

    #[tokio::test]
    async fn wakes_a_harness_s_scheduler_a_task_blocked_on_its_missing_definition_runs_once_a_contribution_brings_it()
     {
        let task = done_task();
        let done = AnyTask::new(task.clone());
        let (value, install) = serve(&done);
        let harness = <dyn Harness>::open(
            Arc::new(MemoryStorage::new()),
            HarnessOptions {
                telemetry: None,
                models: HarnessModels::Models(create_models(None)),
                identity: None,
                registry: registry_reader::<ToolRegistration>(value, &context()),
                settings: None,
                env: None,
                conversation_created: None,
                now: None,
                set_timer: None,
                on_wake: None,
                on_report: None,
                read_only: None,
            },
            &context(),
        )
        .await
        .unwrap();
        harness.resume().unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let id = root
            .commit(
                Box::new(move |tx| {
                    async move {
                        let id = tx
                            .create_task(
                                &task,
                                JsonValue::Null,
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await?;
                        Ok(Box::new(id) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .map(|value| downcast_commit::<TaskId>(value).unwrap())
            .unwrap();
        let waiting = harness.clone();
        let done_wait = tokio::spawn(async move { waiting.wait_for_task(id, &context()).await });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        install();
        let settled = done_wait.await.unwrap().unwrap();
        match settled.state.outcome() {
            Some(TaskOutcome::Completed { result }) => assert_eq!(*result, JsonValue::Null),
            other => panic!("expected a completed outcome, got {other:?}"),
        }
        harness.close(&context()).await.unwrap();
    }
}

/// Follows the root conversation's entry kinds; records how the observation ended.
#[derive(Default)]
struct Viewer {
    kinds: Mutex<Vec<String>>,
    ended: Mutex<Option<WatchEnd>>,
}

impl Viewer {
    fn set(&self, view: &ConversationView) {
        *self.kinds.lock() = view
            .entries
            .iter()
            .map(|entry| entry.kind.clone())
            .collect();
    }

    fn has(&self, kind: &str) -> bool {
        self.kinds.lock().iter().any(|each| each == kind)
    }
}

impl Observer<ConversationView> for Viewer {
    fn advance(
        &self,
        call: WatchCall<ConversationView>,
        _context: &Context,
    ) -> Result<(), AbortReason> {
        if let WatchCall::Value { value, .. } = call {
            self.set(&value);
        }
        Ok(())
    }

    fn end(&self, end: WatchEnd) {
        *self.ended.lock() = Some(end);
    }
}

/// `Durable`: opens a Harness over fresh memory storage with its root.
async fn open_durable() -> Arc<dyn Harness> {
    let harness = <dyn Harness>::open(
        Arc::new(MemoryStorage::new()),
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry: create_registry::<ToolRegistration>(),
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: None,
            read_only: None,
        },
        &context(),
    )
    .await
    .unwrap();
    harness.root(&context(), None).await.unwrap();
    harness
}

/// `Durable.write(kind)`.
async fn write(harness: &dyn Harness, kind: &str) {
    let root = harness
        .conversation(ROOT_CONVERSATION_ID, &context())
        .await
        .unwrap()
        .unwrap();
    let draft: SubmissionDraft =
        serde_json::from_value(json!({ "type": "write", "entry": { "kind": kind } })).unwrap();
    root.submit(draft, &context()).await.unwrap();
}

/// `Viewer`: follows the root conversation of `harness`.
async fn follow(harness: &dyn Harness) -> (Arc<Viewer>, pi_durable::types::Detach) {
    let viewer = Arc::new(Viewer::default());
    let observation = harness
        .observe_conversation(ROOT_CONVERSATION_ID, viewer.clone(), &context(), None)
        .await
        .unwrap();
    viewer.set(&observation.value);
    (viewer, observation.detach)
}

async fn pause(ms: u64) {
    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
}

mod durable_s_views_from_other_objects_slice_8_5_s1 {
    use super::*;

    #[tokio::test]
    async fn a_follower_of_a_contributed_harness_fails_when_that_harness_s_session_closes_and_follows_the_next_one()
     {
        let first = open_durable().await;
        let (viewer, _detach) = follow(first.as_ref()).await;
        pause(10).await;
        write(first.as_ref(), "app.first").await;
        pause(10).await;
        assert!(viewer.has("app.first"));
        // The Session closes: the follower fails (S1).
        first.close(&context()).await.unwrap();
        pause(10).await;
        match viewer.ended.lock().clone() {
            Some(WatchEnd::Failed { error }) => assert_eq!(message(&error), "session closed"),
            other => panic!("expected a failed end, got {other:?}"),
        }
        // The next Harness: a new follower follows it.
        let second = open_durable().await;
        let (viewer, detach) = follow(second.as_ref()).await;
        pause(50).await;
        assert!(viewer.ended.lock().is_none());
        assert!(!viewer.has("app.first"));
        write(second.as_ref(), "app.second").await;
        pause(10).await;
        assert!(viewer.has("app.second"));
        detach();
        second.close(&context()).await.unwrap();
    }
}
