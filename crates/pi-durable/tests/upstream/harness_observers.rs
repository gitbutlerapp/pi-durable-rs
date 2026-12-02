//! Port of packages/durable/test/harness-observers.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tasks are typed over JSON (`Task<JsonValue, JsonValue, JsonValue, ()>`); `null` input is `JsonValue::Null`.
//!   `harness.commit()` is `Session::commit` of the Harness behind the handle ([`harness_commit`]).
//! - Observer calls, task graphs and views are compared as their JSON; errors by message, as vitest's `toEqual`
//!   compares them. `expect.objectContaining` is `assert_match_object`.
//! - The garbage collection cases (`--expose-gc`, `WeakRef`) hold `Weak` references to the `Arc`s upstream holds
//!   `WeakRef`s to: the observers, the task document watch, the Harness, the document's first value (its `Json`
//!   object) and the view's first value (its `entries`, the list revisions share). `collect()` yields to the runtime
//!   and sleeps briefly, so work of the Harness that holds them finishes. A context has no `Weak` of its own: each
//!   attached context carries a marker `Arc` (a context value), and the case holds a `Weak` to it, which lives as
//!   long as the context. The task graph's first value is a plain Rust value (`TaskGraph`, nodes of IDs, strings and
//!   copied JSON) handed to the caller by value, with no shared allocation Durable could keep, so for it the case
//!   checks only its context.
//! - `storage.scanEntries` replaced on the instance is [`ScanGate`], which wraps a `ControlledStorage` and delegates
//!   every Storage method, holding `scanEntries` while armed.
//! - The `(store)` variant of "is never made for an absent conversation" is not ported: store-storage is an excluded
//!   storage backend (sync/paths.toml), out of scope for the port. The memory and sqlite variants are ported.
//! - `structuredClone(change)` equal to the change is a JSON round trip of the change equal to it.
//! - `eventually()` polls in real time (`crate::chat_support::wait_for`), since the Harness's work runs as tokio
//!   tasks a flush of the test does not always wait for.

use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use chord::context::{
    Context, ContextKey, create_context_key, with_abort_signal, with_context_value,
};
use chord::delta::Json;
use chord::json::JsonValue;
use chord::watch::{PlainError, WatchCall, WatchEnd, WatchHandle};
use futures::FutureExt;
use futures::future::{BoxFuture, maybe_done};
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::types::ModelThinkingLevel;
use pi_durable::documents::{AnyDocToken, define_doc};
use pi_durable::harness::define::define_extension;
use pi_durable::harness::harness::harness_impl;
use pi_durable::harness::task_graph::TaskGraph;
use pi_durable::harness::types::{
    AgentChange, AnyTask, CommitValue, Conversation, Extension, Harness, downcast_commit,
};
use pi_durable::harness::view::ConversationView;
use pi_durable::ids::id_from_number;
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitResult, CommonDocDefinition, ConversationId, ConversationQuery, ConversationRecord,
    Cursor, Detach, DocArgs, DocDefinition, DocumentAddress, DocumentPoint, DocumentQuery,
    DocumentRecord, DocumentSemantics, DocumentWatch, EntryDraft, EntryId, EntryQuery, EntryRecord,
    HeadMarker, JsonObject, Observer, Page, PhaseHandler, Seq, Session, SessionEnd, Storage,
    StorageWrite, StoredDocument, StoredEntry, SubmissionId, SubmissionQuery, SubmissionRecord,
    Task, TaskDefinition, TaskId, TaskOptions, TaskOwnership, TaskQuery, TaskRecord, Tx,
};
use pi_js::{AbortController, AbortReason};
use serde::Serialize;
use serde_json::json;

use crate::chat_support::wait_for;
use crate::session_support::{
    ControlledStorage, ValueCall, assert_match_object, assert_throws, context, flush, message,
    on_value, plain_error,
};
use crate::task_support::{
    Deferred, OpenTasksOptions, OpenedTasks, Promise, completed, deferred, open_tasks, settled,
};

type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

/// `Progress`: `{ lines: string[] }`, task-scoped.
static PROGRESS: LazyLock<AnyDocToken> = LazyLock::new(|| {
    define_doc(DocDefinition::<JsonValue> {
        common: CommonDocDefinition {
            kind: "test.observers.progress".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        },
        semantics: DocumentSemantics::Task,
        initial: Arc::new(|| Ok(Json::from(json!({ "lines": [] })))),
        _value: std::marker::PhantomData,
    })
    .unwrap()
    .erased()
});

/// `(await tx.doc(Progress, id)).lines.push(line)`.
async fn push_line(tx: &dyn Tx, id: TaskId, line: &str) -> Result<(), AbortReason> {
    tx.doc(&PROGRESS, DocArgs::owned(id), None)
        .await?
        .at("lines")
        .map_err(AbortReason::error)?
        .push([Json::from(json!(line))])
        .map_err(AbortReason::error)?;
    Ok(())
}

/// A one-phase task definition of `name` running `run`, with an abort handler that does nothing.
fn one_phase(name: &str, run: PhaseHandler<JsonValue, JsonValue, JsonValue, ()>) -> JsonTask {
    let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
        IndexMap::new();
    phases.insert("run".to_owned(), run);
    define_task(TaskDefinition {
        name: name.to_owned(),
        version: 1,
        initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

/// A task that writes its progress document, waits for `gate`, then completes, which retires the document.
fn writer(name: &str, gate: Promise<()>, written: Deferred) -> JsonTask {
    one_phase(
        name,
        Arc::new(move |task, runtime, ctx| {
            let (gate, written) = (gate.clone(), written.clone());
            async move {
                let id = task.id;
                runtime
                    .commit(
                        Box::new(move |tx, _current| {
                            async move {
                                push_line(tx, id, "started").await?;
                                Ok(None)
                            }
                            .boxed()
                        }),
                        &ctx,
                        None,
                    )
                    .await?;
                written.resolve(());
                gate.await?;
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
    )
}

/// A task that completes at once.
fn completing(name: &str) -> JsonTask {
    one_phase(
        name,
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
    )
}

/// An end as vitest's `toEqual` sees it: its kind, and its error's message.
fn end_json(end: &WatchEnd) -> JsonValue {
    match end {
        WatchEnd::ListenerError { error } | WatchEnd::Failed { error } => {
            json!({ "kind": end.kind(), "error": message(error) })
        }
        _ => json!({ "kind": end.kind() }),
    }
}

/// A recorded observer call.
#[derive(Clone)]
enum Call<T> {
    Advance { call: WatchCall<T>, adopting: bool },
    End(WatchEnd),
}

type Calls<T> = Arc<Mutex<Vec<Call<T>>>>;

fn calls_json<T: Serialize>(calls: &Calls<T>) -> JsonValue {
    JsonValue::Array(
        calls
            .lock()
            .iter()
            .map(|call| match call {
                Call::Advance { call, adopting } => {
                    json!({ "advance": serde_json::to_value(call).unwrap(), "adopting": adopting })
                }
                Call::End(end) => json!({ "end": end_json(end) }),
            })
            .collect(),
    )
}

/// An observer recording each call and whether it ran inside the storage's `adopt`.
struct Recorder<T> {
    calls: Calls<T>,
    storage: Arc<ControlledStorage>,
}

impl<T: Send + Sync> Observer<T> for Recorder<T> {
    fn advance(&self, call: WatchCall<T>, _context: &Context) -> Result<(), AbortReason> {
        // Durable never sends a failure call.
        if let WatchCall::Failed { .. } = call {
            return Err(plain_error("Unexpected failure call"));
        }
        let adopting = self.storage.adopting.load(Ordering::SeqCst);
        self.calls.lock().push(Call::Advance { call, adopting });
        Ok(())
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        self.calls.lock().push(Call::End(end));
        Ok(())
    }
}

fn recorder<T: Send + Sync + 'static>(
    storage: &Arc<ControlledStorage>,
) -> (Calls<T>, Arc<dyn Observer<T>>) {
    let calls: Calls<T> = Arc::default();
    let observer = Arc::new(Recorder {
        calls: calls.clone(),
        storage: storage.clone(),
    });
    (calls, observer)
}

/// An observer from two closures.
struct FnObserver<A, E> {
    advance: A,
    end: E,
}

impl<T, A, E> Observer<T> for FnObserver<A, E>
where
    A: Fn(WatchCall<T>) -> Result<(), AbortReason> + Send + Sync,
    E: Fn(WatchEnd) -> Result<(), AbortReason> + Send + Sync,
{
    fn advance(&self, call: WatchCall<T>, _context: &Context) -> Result<(), AbortReason> {
        (self.advance)(call)
    }

    fn end(&self, end: WatchEnd) -> Result<(), AbortReason> {
        (self.end)(end)
    }
}

/// `{ advance() {}, end() {} }`.
fn quiet<T: 'static>() -> Arc<dyn Observer<T>> {
    Arc::new(FnObserver {
        advance: |_call: WatchCall<T>| Ok(()),
        end: |_end| Ok(()),
    })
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

/// `harness.commit(change, context)`; the commit takes its place on the line at the call.
fn harness_commit<T: Send + 'static>(
    harness: &dyn Harness,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> BoxFuture<'static, Result<T, AbortReason>> {
    harness_impl(harness)
        .expect("a Harness")
        .commit(Box::new(f), &context(), None)
}

/// `{ kind: "note", data: {} }`.
fn note() -> EntryDraft {
    serde_json::from_value(json!({ "kind": "note", "data": {} })).expect("an entry draft")
}

/// `root.commit((tx) => tx.appendEntry(root.id, { kind: "note", data: {} }), context)`.
async fn append_note(root: &dyn Conversation) -> Result<EntryRecord, AbortReason> {
    let id = root.id();
    commit(root, move |tx| tx.append_entry(id, note())).await
}

/// `{ ownership: { kind: "conversation" } }`.
fn conversation_owned() -> TaskOptions {
    TaskOptions::new(TaskOwnership::Conversation)
}

/// A Harness with a writer task started in the root conversation and its progress document written.
struct Writer {
    harness: Arc<dyn Harness>,
    storage: Arc<ControlledStorage>,
    root: Arc<dyn Conversation>,
    id: TaskId,
    gate: Deferred,
}

impl Writer {
    fn finish(&self) {
        self.gate.resolve(());
    }
}

async fn open_writer() -> Writer {
    let storage = Arc::new(ControlledStorage::new());
    let gate = deferred::<()>();
    let written = deferred::<()>();
    let task = writer(
        "test.observers.writer",
        gate.promise.clone(),
        written.clone(),
    );
    let OpenedTasks { harness, .. } = open_tasks(
        storage.clone(),
        vec![AnyTask::new(task.clone())],
        OpenTasksOptions::default(),
    )
    .await
    .unwrap();
    let root = harness.root(&context(), None).await.unwrap();
    let id = commit(root.as_ref(), move |tx| {
        async move {
            tx.create_task(&task, JsonValue::Null, conversation_owned())
                .await
        }
        .boxed()
    })
    .await
    .unwrap();
    harness.resume().unwrap();
    written.promise.clone().await.unwrap();
    Writer {
        harness,
        storage,
        root,
        id,
        gate,
    }
}

/// Yields to the runtime, with short real sleeps, until work of the Harness that may hold what the case watches has
/// finished.
async fn collect() {
    for _ in 0..5 {
        flush().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The error a failure end carries.
fn failure_of(end: &WatchEnd) -> Option<&AbortReason> {
    match end {
        WatchEnd::Failed { error } | WatchEnd::ListenerError { error } => Some(error),
        _ => None,
    }
}

mod observeconversation_and_observetaskgraph {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn start_at_the_current_value_and_advance_at_the_publication_with_the_same_change_a_watch_gets()
     {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let (view_calls, view) = recorder::<ConversationView>(&storage);
        let view_observation = harness
            .observe_conversation(root.id(), view, &context(), None)
            .await
            .unwrap();
        let (graph_calls, graph) = recorder::<TaskGraph>(&storage);
        let graph_observation = harness.observe_task_graph(graph, &context()).await.unwrap();
        assert_eq!(view_observation.value.conversation.id, root.id());
        assert_eq!(
            serde_json::to_value(&graph_observation.value).unwrap(),
            json!({ "tasks": {} })
        );
        let watch = root.watch(&context(), None).await.unwrap();
        let watched: Arc<Mutex<Vec<WatchCall<ConversationView>>>> = Arc::default();
        {
            let watched = watched.clone();
            watch
                .start(Arc::new(move |change, _context| {
                    watched.lock().push(change);
                    async { Ok(()) }.boxed()
                }))
                .unwrap();
        }
        let entry = append_note(root.as_ref()).await.unwrap();
        assert_eq!(view_calls.lock().len(), 1);
        let (advance, adopting) = match view_calls.lock()[0].clone() {
            Call::Advance { call, adopting } => (call, adopting),
            Call::End(_) => panic!("an advance"),
        };
        // Published once Storage stored it, outside its call.
        assert!(!adopting);
        let WatchCall::Value { value, retired, .. } = &advance else {
            panic!("a value call");
        };
        assert!(!retired);
        assert_eq!(value.entries.last().map(|entry| entry.id), Some(entry.id));
        flush().await;
        assert_eq!(
            serde_json::to_value(&*watched.lock()).unwrap(),
            serde_json::to_value([&advance]).unwrap()
        );
        // No task changed: the graph got nothing.
        assert_eq!(calls_json(&graph_calls), json!([]));
        view_observation.detach();
        append_note(root.as_ref()).await.unwrap();
        assert_eq!(view_calls.lock().len(), 1);
        watch.stop().await;
        let graph_watch = harness.watch_task_graph(&context()).await.unwrap();
        harness.close(&context()).await.unwrap();
        // S1: a Session close fails an observer (it may follow the next Session); a watch ends `ended`.
        assert_eq!(
            calls_json(&graph_calls),
            json!([{ "end": { "kind": "failed", "error": "session closed" } }])
        );
        assert_eq!(
            end_json(&graph_watch.closed().await),
            json!({ "kind": "ended" })
        );
    }

    #[tokio::test]
    async fn end_with_the_error_that_failed_the_harness() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let (graph_calls, graph) = recorder::<TaskGraph>(&storage);
        harness.observe_task_graph(graph, &context()).await.unwrap();
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        assert_throws(append_note(root.as_ref()).await, "disk gone");
        harness.closed().await;
        assert_eq!(
            calls_json(&graph_calls),
            json!([{ "end": { "kind": "failed", "error": "disk gone" } }])
        );
        let calls = graph_calls.lock();
        let Call::End(end) = &calls[0] else {
            panic!("an end");
        };
        assert!(failure_of(end).is_some_and(|error| error.ptr_eq(&failure)));
    }

    #[tokio::test]
    async fn report_a_throwing_observer_detach_it_and_end_it_with_the_error_and_keep_the_view_going()
     {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks {
            harness,
            reports,
            infos,
            ..
        } = open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
            .await
            .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let bug = plain_error("observer bug");
        let ends: Arc<Mutex<Vec<WatchEnd>>> = Arc::default();
        {
            let (bug, ends) = (bug.clone(), ends.clone());
            harness
                .observe_conversation(
                    root.id(),
                    Arc::new(FnObserver {
                        advance: move |_call: WatchCall<ConversationView>| Err(bug.clone()),
                        end: move |end| {
                            ends.lock().push(end);
                            Ok(())
                        },
                    }),
                    &context(),
                    None,
                )
                .await
                .unwrap();
        }
        let (healthy_calls, healthy) = recorder::<ConversationView>(&storage);
        harness
            .observe_conversation(root.id(), healthy, &context(), None)
            .await
            .unwrap();
        append_note(root.as_ref()).await.unwrap();
        append_note(root.as_ref()).await.unwrap();
        {
            let reports = reports.lock();
            assert_eq!(reports.len(), 1);
            assert!(reports[0].ptr_eq(&bug));
        }
        assert_eq!(
            serde_json::to_value(&*infos.lock()).unwrap(),
            json!([{ "kind": "listener_error" }])
        );
        {
            let ends = ends.lock();
            assert_eq!(
                ends.iter().map(end_json).collect::<Vec<_>>(),
                [json!({ "kind": "listener_error", "error": "observer bug" })]
            );
            assert!(failure_of(&ends[0]).is_some_and(|error| error.ptr_eq(&bug)));
        }
        assert_eq!(healthy_calls.lock().len(), 2);
        harness.close(&context()).await.unwrap();
        assert_eq!(ends.lock().len(), 1);
        assert!(matches!(harness.closed().await, SessionEnd::Closed));
    }

    #[tokio::test]
    async fn reject_never_throw_on_a_closed_harness() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        harness.close(&context()).await.unwrap();
        let view = harness.observe_conversation(
            root.id(),
            recorder::<ConversationView>(&storage).1,
            &context(),
            None,
        );
        let graph = harness.observe_task_graph(recorder::<TaskGraph>(&storage).1, &context());
        assert_throws(view.await.map(|_| ()), "Session is closed");
        assert_throws(graph.await.map(|_| ()), "Session is closed");
    }

    #[tokio::test]
    async fn reject_an_attachment_cancelled_while_it_waits_on_the_line_and_attach_nothing() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        let (view_calls, view) = recorder::<ConversationView>(&storage);
        let (graph_calls, graph) = recorder::<TaskGraph>(&storage);
        // A commit holds the line, so both attachments wait behind it.
        let held = storage.hold_commits();
        let committing = {
            let id = root.id();
            root.commit(
                Box::new(move |tx| {
                    async move { Ok(Box::new(tx.append_entry(id, note()).await?) as CommitValue) }
                        .boxed()
                }),
                &context(),
                None,
            )
        };
        held.entered().await;
        let controller = AbortController::new();
        let cancelled = with_abort_signal(controller.signal(), &context());
        let attaching_view = harness.observe_conversation(root.id(), view, &cancelled, None);
        let attaching_graph = harness.observe_task_graph(graph, &cancelled);
        controller.abort(Some(plain_error("gone")));
        held.release();
        committing.await.unwrap();
        assert_throws(attaching_view.await.map(|_| ()), "gone");
        assert_throws(attaching_graph.await.map(|_| ()), "gone");
        append_note(root.as_ref()).await.unwrap();
        harness.close(&context()).await.unwrap();
        assert_eq!(calls_json(&view_calls), json!([]));
        assert_eq!(calls_json(&graph_calls), json!([]));
    }

    #[tokio::test]
    async fn advance_a_graph_observer_with_a_blocked_refresh_outside_any_commit() {
        let missing = completing("test.observers.missing");
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks {
            harness, registry, ..
        } = open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
            .await
            .unwrap();
        let (graph_calls, graph) = recorder::<TaskGraph>(&storage);
        let observation = harness.observe_task_graph(graph, &context()).await.unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        // Scheduling is not resumed: the task stays pending, blocked while its definition is missing.
        let id = {
            let missing = missing.clone();
            commit(root.as_ref(), move |tx| {
                async move {
                    tx.create_task(&missing, JsonValue::Null, conversation_owned())
                        .await
                }
                .boxed()
            })
            .await
            .unwrap()
        };
        let key = id.to_string();
        let calls = calls_json(&graph_calls);
        assert_match_object(
            &calls,
            &json!([{
                "advance": {
                    "kind": "value",
                    "value": { "tasks": { key.clone(): { "blocked": "missing_task" } } },
                    "ops": [["s", ["tasks", key.clone()], { "blocked": "missing_task" }]],
                    "retired": false,
                },
                "adopting": false,
            }]),
        );
        assert_eq!(
            calls[0]["advance"]["value"]["tasks"]
                .as_object()
                .map(|tasks| tasks.len()),
            Some(1)
        );
        let mut extension = Extension::new("late");
        extension.tasks = Some(vec![AnyTask::new(missing.clone())]);
        registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        wait_for(|| graph_calls.lock().len() == 2, None).await;
        // The registry change re-derives the reason on the line, with no commit and outside the storage's `adopt`.
        let second = calls_json(&graph_calls)[1].clone();
        assert_eq!(second["adopting"], json!(false));
        assert_eq!(second["advance"]["kind"], json!("value"));
        assert_eq!(second["advance"]["retired"], json!(false));
        assert_eq!(
            second["advance"]["ops"],
            json!([["d", ["tasks", key.clone(), "blocked"]]])
        );
        assert!(second["advance"]["value"]["tasks"][&key].is_object());
        assert!(
            second["advance"]["value"]["tasks"][&key]
                .get("blocked")
                .is_none()
        );
        harness.resume().unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        observation.detach();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keep_no_detached_observer_alive() {
        let storage = Arc::new(ControlledStorage::new());
        let OpenedTasks { harness, .. } =
            open_tasks(storage.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        type Attached = (
            Vec<Detach>,
            Weak<dyn Observer<ConversationView>>,
            Weak<dyn Observer<TaskGraph>>,
        );
        /// Attach observers only the Harness references; `detach` says whether to detach them before returning.
        async fn attach(harness: &dyn Harness, root: ConversationId, detach: bool) -> Attached {
            let view = quiet::<ConversationView>();
            let graph = quiet::<TaskGraph>();
            let (weak_view, weak_graph) = (Arc::downgrade(&view), Arc::downgrade(&graph));
            let observations = vec![
                harness
                    .observe_conversation(root, view, &context(), None)
                    .await
                    .unwrap()
                    .detach,
                harness
                    .observe_task_graph(graph, &context())
                    .await
                    .unwrap()
                    .detach,
            ];
            if detach {
                for observation in &observations {
                    observation();
                }
            }
            (observations, weak_view, weak_graph)
        }
        // Control: attached observers stay, so the collection below is real.
        let attached = attach(harness.as_ref(), root.id(), false).await;
        collect().await;
        assert!(attached.1.upgrade().is_some());
        assert!(attached.2.upgrade().is_some());
        for observation in &attached.0 {
            observation();
        }

        let detached = attach(harness.as_ref(), root.id(), true).await;
        collect().await;
        assert!(detached.1.upgrade().is_none());
        assert!(detached.2.upgrade().is_none());
        harness.close(&context()).await.unwrap();
    }

    /// A context value that lives exactly as long as the context carrying it.
    struct Marker;

    static MARKER: LazyLock<ContextKey<Arc<Marker>>> =
        LazyLock::new(|| create_context_key("test.observers.marker"));

    // ERNDL-1289 (D92): a follower such as Chord's `self.follow` keeps only an observation's `detach`, so the first
    // value must not stay reachable through the observer Durable keeps.
    // ERNDL-1289 (D118): nor the context each attached with, which a release closure made in `attach` kept.
    #[tokio::test]
    async fn keep_no_observer_s_first_value_once_a_later_one_replaced_it_nor_the_context_it_attached_with()
     {
        // Every commit a base, and a storage that keeps no admitted batch: only an observer could keep the first value.
        let notes = define_doc(DocDefinition::<JsonValue> {
            common: CommonDocDefinition {
                kind: "test.observers.first-values".to_owned(),
                version: 1,
                migrate: None,
                checkpoint_when: Arc::new(|_, _, _| Ok(true)),
            },
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| Ok(Json::from(json!({ "text": "" })))),
            _value: std::marker::PhantomData,
        })
        .unwrap()
        .erased();
        let missing = completing("test.observers.first-values.missing");
        let OpenedTasks { harness, .. } = open_tasks(
            Arc::new(MemoryStorage::new()),
            Vec::new(),
            OpenTasksOptions::default(),
        )
        .await
        .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        {
            let notes = notes.clone();
            harness_commit(harness.as_ref(), move |tx| {
                async move { set_text(tx, &notes, "first").await }.boxed()
            })
            .await
            .unwrap();
        }
        /// Attaches the three observers, each with a context of its own, keeping of each observation only its
        /// `detach`, and weak references to its value (the view's entries and the document's) and its context.
        async fn attach(
            harness: &dyn Harness,
            root: ConversationId,
            notes: &AnyDocToken,
        ) -> (
            Vec<Detach>,
            Weak<[Arc<EntryRecord>]>,
            Weak<chord::delta::JsonObject>,
            Vec<Weak<Marker>>,
        ) {
            let markers: Vec<Arc<Marker>> = (0..3).map(|_| Arc::new(Marker)).collect();
            let contexts: Vec<Context> = markers
                .iter()
                .map(|marker| {
                    let signalled = with_abort_signal(AbortController::new().signal(), &context());
                    with_context_value(&MARKER, marker.clone(), &signalled)
                })
                .collect();
            let view = harness
                .observe_conversation(root, quiet(), &contexts[0], None)
                .await
                .unwrap();
            let graph = harness
                .observe_task_graph(quiet(), &contexts[1])
                .await
                .unwrap();
            let doc = harness
                .observe_doc(notes, DocArgs::session(), quiet(), &contexts[2])
                .await
                .unwrap()
                .unwrap();
            let Json::Object(first) = &doc.value else {
                panic!("an object value");
            };
            (
                vec![view.detach, graph.detach, doc.detach.clone()],
                Arc::downgrade(&view.value.entries),
                Arc::downgrade(first),
                markers.iter().map(Arc::downgrade).collect(),
            )
        }
        let (detach, first_view, first_doc, contexts) =
            attach(harness.as_ref(), root.id(), &notes).await;
        // Scheduling is not resumed: the task only changes the graph.
        {
            let (notes, id) = (notes.clone(), root.id());
            harness_commit(harness.as_ref(), move |tx| {
                async move {
                    set_text(tx, &notes, "second").await?;
                    tx.append_entry(id, EntryDraft::new("note")).await?;
                    let mut options = conversation_owned();
                    options.conversation_id = Some(id);
                    tx.create_task(&missing, JsonValue::Null, options).await?;
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }
        collect().await;
        assert_eq!(
            [
                first_view.upgrade().is_none(),
                first_doc.upgrade().is_none()
            ],
            [true, true]
        );
        assert_eq!(
            contexts
                .iter()
                .map(|attached| attached.upgrade().is_none())
                .collect::<Vec<_>>(),
            [true, true, true]
        );
        for release in &detach {
            release();
        }
        harness.close(&context()).await.unwrap();
    }
}

/// `(await tx.doc(token)).text = text`.
async fn set_text(tx: &dyn Tx, token: &AnyDocToken, text: &str) -> Result<(), AbortReason> {
    tx.doc(token, DocArgs::session(), None)
        .await?
        .set("text", Json::from(json!(text)))
        .map_err(AbortReason::error)
}

/// A `ControlledStorage` whose `scanEntries` waits, once armed, until `scanned` resolves, after resolving `scanning`.
struct ScanGate {
    inner: Arc<ControlledStorage>,
    gate: Mutex<Option<(Deferred, Deferred)>>,
}

#[async_trait]
impl Storage for ScanGate {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        commit_context: &Context,
    ) -> Result<CommitResult, AbortReason> {
        self.inner.commit(batches, receive, commit_context).await
    }

    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        publish_context: &Context,
    ) -> Result<(), AbortReason> {
        self.inner.publishing(publish, publish_context)
    }

    async fn mint_id(&self) -> Result<u64, AbortReason> {
        self.inner.mint_id().await
    }

    async fn conversation(
        &self,
        id: ConversationId,
        call_context: &Context,
    ) -> Result<Option<ConversationRecord>, AbortReason> {
        self.inner.conversation(id, call_context).await
    }

    async fn scan_conversations(
        &self,
        query: &ConversationQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<ConversationRecord, Cursor>, AbortReason> {
        self.inner
            .scan_conversations(query, limit, cursor, call_context)
            .await
    }

    async fn entry(
        &self,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry(id, call_context).await
    }

    async fn entry_in(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        call_context: &Context,
    ) -> Result<Option<StoredEntry>, AbortReason> {
        self.inner.entry_in(conversation_id, id, call_context).await
    }

    async fn find_latest_head_marker(
        &self,
        conversation_id: ConversationId,
        at_or_before_entry_id: Option<EntryId>,
        call_context: &Context,
    ) -> Result<Option<HeadMarker>, AbortReason> {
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
        let gate = self.gate.lock().clone();
        if let Some((scanning, scanned)) = gate {
            scanning.resolve(());
            scanned.promise.clone().await?;
        }
        self.inner
            .scan_entries(query, limit, cursor, call_context)
            .await
    }

    async fn task(
        &self,
        id: TaskId,
        call_context: &Context,
    ) -> Result<Option<TaskRecord>, AbortReason> {
        self.inner.task(id, call_context).await
    }

    async fn scan_tasks(
        &self,
        query: &TaskQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<TaskRecord, Cursor>, AbortReason> {
        self.inner
            .scan_tasks(query, limit, cursor, call_context)
            .await
    }

    async fn submission(
        &self,
        id: SubmissionId,
        call_context: &Context,
    ) -> Result<Option<SubmissionRecord>, AbortReason> {
        self.inner.submission(id, call_context).await
    }

    async fn scan_submissions(
        &self,
        query: &SubmissionQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<SubmissionRecord, Cursor>, AbortReason> {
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
        self.inner.find_document(address, at, call_context).await
    }

    async fn document(
        &self,
        id: pi_durable::types::DocumentId,
        at: DocumentPoint,
        call_context: &Context,
    ) -> Result<Option<StoredDocument>, AbortReason> {
        self.inner.document(id, at, call_context).await
    }

    async fn scan_documents(
        &self,
        query: &DocumentQuery,
        limit: usize,
        cursor: Option<&Cursor>,
        call_context: &Context,
    ) -> Result<Page<DocumentRecord, Cursor>, AbortReason> {
        self.inner
            .scan_documents(query, limit, cursor, call_context)
            .await
    }

    async fn close(&self, close_context: &Context) -> Result<(), AbortReason> {
        self.inner.close(close_context).await
    }
}

fn thinking(level: ModelThinkingLevel) -> AgentChange {
    AgentChange {
        thinking_level: Some(Some(level)),
        ..Default::default()
    }
}

// ERNDL-1289 round 1 (Astra M1): a reader that reused a mount put it back after its last observer let it go, though
// it missed the publications since; round 2: an absent conversation keeps its rejection.
mod a_mount_at_an_observer_s_attachment {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `is never made for an absent conversation, which rejects as before (${name})`.
    async fn absent_conversation_rejects(storage: Arc<dyn Storage>) {
        let OpenedTasks { harness, .. } =
            open_tasks(storage, Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let rejected = harness
            .observe_conversation(id_from_number(12345), quiet(), &context(), None)
            .await
            .err();
        // The Session stays usable.
        harness.root(&context(), None).await.unwrap();
        harness.close(&context()).await.unwrap();
        let rejected = rejected.expect("a rejection");
        assert!(
            rejected.downcast_ref::<PlainError>().is_some(),
            "{rejected}"
        );
        assert_eq!(message(&rejected), "Conversation 12345 does not exist");
    }

    #[tokio::test]
    async fn is_never_made_for_an_absent_conversation_which_rejects_as_before_memory() {
        absent_conversation_rejects(Arc::new(MemoryStorage::new())).await;
    }

    #[tokio::test]
    async fn is_never_made_for_an_absent_conversation_which_rejects_as_before_sqlite() {
        absent_conversation_rejects(Arc::new(
            open_node_sqlite_storage(":memory:", Default::default())
                .await
                .unwrap(),
        ))
        .await;
    }

    // The `(store)` variant is not ported: store-storage is an excluded storage backend (sync/paths.toml).

    #[tokio::test]
    async fn is_hydrated_again_when_its_last_observer_leaves_while_a_new_one_reads_its_window() {
        let storage = Arc::new(ControlledStorage::new());
        let gated = Arc::new(ScanGate {
            inner: storage.clone(),
            gate: Mutex::new(None),
        });
        let OpenedTasks { harness, .. } =
            open_tasks(gated.clone(), Vec::new(), OpenTasksOptions::default())
                .await
                .unwrap();
        let root = harness.root(&context(), None).await.unwrap();
        root.configure(thinking(ModelThinkingLevel::Low), &context())
            .await
            .unwrap();
        let old = harness
            .observe_conversation(root.id(), quiet(), &context(), None)
            .await
            .unwrap();
        // A commit admitted and still being written while the new reader reads its window.
        let write = storage.hold_commits();
        let committing = root.configure(thinking(ModelThinkingLevel::High), &context());
        write.entered().await;
        let scanning = deferred::<()>();
        let scanned = deferred::<()>();
        *gated.gate.lock() = Some((scanning.clone(), scanned.clone()));
        let latest: Arc<Mutex<Option<ConversationView>>> = Arc::default();
        let reading = {
            let latest = latest.clone();
            harness.observe_conversation(
                root.id(),
                Arc::new(FnObserver {
                    advance: move |call: WatchCall<ConversationView>| {
                        if let WatchCall::Value { value, .. } = call {
                            *latest.lock() = Some(value);
                        }
                        Ok(())
                    },
                    end: |_end| Ok(()),
                }),
                &context(),
                None,
            )
        };
        scanning.promise.clone().await.unwrap();
        // The last observer leaves, then the commit publishes: no mount takes it.
        old.detach();
        write.release();
        committing.await.unwrap();
        scanned.resolve(());
        let reader = reading.await.unwrap();
        {
            let id = root.id();
            commit(root.as_ref(), move |tx| {
                tx.append_entry(id, EntryDraft::new("note"))
            })
            .await
            .unwrap();
        }
        let level = |view: Option<&ConversationView>| {
            view.map(|view| {
                serde_json::to_value(&view.docs).unwrap()["pi.agent"]["thinkingLevel"].clone()
            })
        };
        let levels = [level(Some(&reader.value)), level(latest.lock().as_ref())];
        reader.detach();
        harness.close(&context()).await.unwrap();
        assert_eq!(levels, [Some(json!("high")), Some(json!("high"))]);
    }
}

/// `harness.watchDoc(Progress, id, context)`, present.
async fn watch_progress(harness: &dyn Harness, id: TaskId) -> DocumentWatch {
    harness
        .watch_doc(&PROGRESS, DocArgs::owned(id), &context())
        .await
        .unwrap()
        .expect("the progress document")
}

/// A listener keeping every change.
fn keep_changes(
    changes: &Arc<Mutex<Vec<WatchCall<JsonObject>>>>,
) -> chord::watch::Listener<WatchCall<JsonObject>> {
    let changes = changes.clone();
    Arc::new(move |change, _context| {
        changes.lock().push(change);
        async { Ok(()) }.boxed()
    })
}

mod task_documents {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn a_watch_delivers_the_retirement_of_the_commit_that_ends_its_task_then_ends_ended() {
        let writer = open_writer().await;
        let (harness, id) = (writer.harness.clone(), writer.id);
        let watch = watch_progress(harness.as_ref(), id).await;
        assert_eq!(
            serde_json::to_value(watch.value()).unwrap(),
            json!({ "lines": ["started"] })
        );
        let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
        watch.start(keep_changes(&changes)).unwrap();
        writer.finish();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(end_json(&watch.closed().await), json!({ "kind": "ended" }));
        assert_eq!(
            serde_json::to_value(&*changes.lock()).unwrap(),
            json!([{ "kind": "value", "value": { "lines": ["started"] }, "ops": [], "retired": true }])
        );
        let first = changes.lock()[0].clone();
        let WatchCall::Value { value, .. } = &first else {
            panic!("a value call");
        };
        assert!(value.same(&watch.value()));
        // The task is terminal: its address is absent for good.
        assert!(
            harness
                .watch_doc(&PROGRESS, DocArgs::owned(id), &context())
                .await
                .unwrap()
                .is_none()
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn an_observer_gets_the_retirement_then_its_end_at_the_publication_of_the_commit_that_ends_the_task()
     {
        let writer = open_writer().await;
        let (harness, storage, id) = (writer.harness.clone(), writer.storage.clone(), writer.id);
        let (progress_calls, progress) = recorder::<JsonObject>(&storage);
        let ended_adopting: Arc<Mutex<Option<bool>>> = Arc::default();
        let observer: Arc<dyn Observer<JsonObject>> = {
            let (advance, end) = (progress.clone(), progress);
            let (storage, ended_adopting) = (storage.clone(), ended_adopting.clone());
            Arc::new(FnObserver {
                advance: move |call| advance.advance(call, &context()),
                end: move |ended| {
                    *ended_adopting.lock() = Some(storage.adopting.load(Ordering::SeqCst));
                    end.end(ended)
                },
            })
        };
        harness
            .observe_doc(&PROGRESS, DocArgs::owned(id), observer, &context())
            .await
            .unwrap()
            .expect("the progress document");
        writer.finish();
        harness.wait_for_task(id, &context()).await.unwrap();
        assert_eq!(
            calls_json(&progress_calls),
            json!([
                {
                    "advance": { "kind": "value", "value": { "lines": ["started"] }, "ops": [], "retired": true },
                    "adopting": false,
                },
                { "end": { "kind": "ended" } },
            ])
        );
        assert_eq!(*ended_adopting.lock(), Some(false));
        harness.close(&context()).await.unwrap();
        assert_eq!(progress_calls.lock().len(), 2);
    }

    #[tokio::test]
    async fn keeps_no_task_document_watch_alive_once_its_task_ended() {
        let writer = open_writer().await;
        let (harness, id) = (writer.harness.clone(), writer.id);
        /// A started watch of the task's document, which only the Harness references.
        async fn acquire(harness: &dyn Harness, id: TaskId) -> Weak<dyn WatchHandle<JsonObject>> {
            let watch = watch_progress(harness, id).await;
            watch
                .start(Arc::new(|_change, _context| async { Ok(()) }.boxed()))
                .unwrap();
            Arc::downgrade(&watch)
        }
        let watch = acquire(harness.as_ref(), id).await;
        // Control: the watch stays while its task runs, so the collection below is real.
        collect().await;
        assert!(watch.upgrade().is_some());
        writer.finish();
        harness.wait_for_task(id, &context()).await.unwrap();
        collect().await;
        assert!(watch.upgrade().is_none());
        // The Harness is the Session kernel; nothing stays pinned for the ended watch.
        assert_eq!(
            harness_impl(harness.as_ref())
                .unwrap()
                .session()
                .document_cache_sizes()
                .attached,
            0
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn a_watch_never_started_when_its_task_ends_still_ends_with_the_harness_s_close_keeping_nothing_of_it()
     {
        /// Acquire a task document's watch, never start it, end its task, and close the Harness.
        async fn acquire() -> (DocumentWatch, Weak<dyn Harness>) {
            let writer = open_writer().await;
            let watch = watch_progress(writer.harness.as_ref(), writer.id).await;
            writer.finish();
            writer
                .harness
                .wait_for_task(writer.id, &context())
                .await
                .unwrap();
            // Its retirement is pending until a start that never comes: the watch is open.
            flush().await;
            let mut closed = pin!(maybe_done(watch.closed()));
            assert!(!settled(closed.as_mut()).await);
            writer.harness.close(&context()).await.unwrap();
            (watch, Arc::downgrade(&writer.harness))
        }
        let (watch, harness) = acquire().await;
        // Closed at the Harness's close, the pending retirement dropped, as for every watch.
        assert_eq!(end_json(&watch.closed().await), json!({ "kind": "ended" }));
        let started = watch.start(Arc::new(|_change, _context| async { Ok(()) }.boxed()));
        assert_eq!(
            started.err().map(|error| error.to_string()),
            Some("Watch is stopped".to_owned())
        );
        collect().await;
        assert!(harness.upgrade().is_none());
    }

    #[tokio::test]
    async fn a_watch_never_started_when_its_task_ends_fails_with_the_harness() {
        let writer = open_writer().await;
        let (harness, storage, id) = (writer.harness.clone(), writer.storage.clone(), writer.id);
        let watch = watch_progress(harness.as_ref(), id).await;
        writer.finish();
        harness.wait_for_task(id, &context()).await.unwrap();
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        assert_throws(append_note(writer.root.as_ref()).await, "disk gone");
        let end = watch.closed().await;
        assert_eq!(
            end_json(&end),
            json!({ "kind": "failed", "error": "disk gone" })
        );
        assert!(failure_of(&end).is_some_and(|error| error.ptr_eq(&failure)));
    }

    #[tokio::test]
    async fn a_watch_busy_in_an_earlier_call_when_its_task_ends_fails_with_the_harness_before_its_retirement_call()
     {
        let writer = open_writer().await;
        let (harness, storage, id) = (writer.harness.clone(), writer.storage.clone(), writer.id);
        let watch = watch_progress(harness.as_ref(), id).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let values: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        {
            let (entered, release, values) = (entered.clone(), release.clone(), values.clone());
            watch
                .start(Arc::new(on_value(
                    move |call: ValueCall<JsonObject>, _context| {
                        let (entered, release, values) =
                            (entered.clone(), release.clone(), values.clone());
                        async move {
                            values
                                .lock()
                                .push(serde_json::to_value(&call.value).unwrap());
                            entered.resolve(());
                            release.promise.clone().await?;
                            Ok(())
                        }
                    },
                )))
                .unwrap();
        }
        harness_commit(harness.as_ref(), move |tx| {
            async move { push_line(tx, id, "more").await }.boxed()
        })
        .await
        .unwrap();
        entered.promise.clone().await.unwrap();
        // The task ends while the listener is busy: its retirement waits behind the running call.
        writer.finish();
        harness.wait_for_task(id, &context()).await.unwrap();
        let failure = plain_error("disk gone");
        storage.fail_next_commit(failure.clone());
        assert_throws(append_note(writer.root.as_ref()).await, "disk gone");
        assert_eq!(
            end_json(&watch.closed().await),
            json!({ "kind": "failed", "error": "disk gone" })
        );
        release.resolve(());
        flush().await;
        assert_eq!(*values.lock(), [json!({ "lines": ["started", "more"] })]);
    }

    #[tokio::test]
    async fn a_watch_whose_retirement_call_runs_when_its_task_ends_ends_only_after_that_call_returns()
     {
        let writer = open_writer().await;
        let (harness, id) = (writer.harness.clone(), writer.id);
        let watch = watch_progress(harness.as_ref(), id).await;
        let entered = deferred::<()>();
        let release = deferred::<()>();
        let returned = Arc::new(AtomicBool::new(false));
        {
            let (entered, release, returned) = (entered.clone(), release.clone(), returned.clone());
            watch
                .start(Arc::new(move |_change, _context| {
                    let (entered, release, returned) =
                        (entered.clone(), release.clone(), returned.clone());
                    async move {
                        entered.resolve(());
                        release.promise.clone().await?;
                        returned.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                    .boxed()
                }))
                .unwrap();
        }
        // An explicit retirement first: its call runs while the task ends, and nothing more is pending.
        harness_commit(harness.as_ref(), move |tx| {
            async move { tx.retire_doc(&PROGRESS, DocArgs::owned(id)).await }.boxed()
        })
        .await
        .unwrap();
        entered.promise.clone().await.unwrap();
        writer.finish();
        harness.wait_for_task(id, &context()).await.unwrap();
        flush().await;
        let mut closed = pin!(maybe_done(watch.closed()));
        assert!(!settled(closed.as_mut()).await);
        release.resolve(());
        closed.as_mut().await;
        let end = closed.as_mut().take_output().expect("the watch's end");
        assert_eq!(end_json(&end), json!({ "kind": "ended" }));
        assert!(returned.load(Ordering::SeqCst));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn hands_listeners_changes_that_keep_nothing_of_the_harness() {
        /// Watch a task document until its task ends, keeping every change, then close the Harness.
        async fn acquire() -> (Vec<WatchCall<JsonObject>>, Weak<dyn Harness>) {
            let writer = open_writer().await;
            let (harness, id) = (writer.harness.clone(), writer.id);
            let watch = watch_progress(harness.as_ref(), id).await;
            let changes: Arc<Mutex<Vec<WatchCall<JsonObject>>>> = Arc::default();
            watch.start(keep_changes(&changes)).unwrap();
            harness_commit(harness.as_ref(), move |tx| {
                async move { push_line(tx, id, "more").await }.boxed()
            })
            .await
            .unwrap();
            flush().await;
            writer.finish();
            harness.wait_for_task(id, &context()).await.unwrap();
            assert_eq!(end_json(&watch.closed().await), json!({ "kind": "ended" }));
            harness.close(&context()).await.unwrap();
            let changes = changes.lock().clone();
            (changes, Arc::downgrade(&harness))
        }
        let (changes, harness) = acquire().await;
        assert_eq!(changes.len(), 2);
        for change in &changes {
            let json = serde_json::to_value(change).unwrap();
            assert_eq!(
                json.as_object().unwrap().keys().collect::<Vec<_>>(),
                ["kind", "value", "ops", "retired"]
            );
            let cloned: JsonValue =
                serde_json::from_str(&serde_json::to_string(change).unwrap()).unwrap();
            assert_eq!(cloned, json);
        }
        collect().await;
        assert!(harness.upgrade().is_none());
    }
}
