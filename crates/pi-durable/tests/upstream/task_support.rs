//! Port of packages/durable/test/task-support.ts at upstream 867444aa6.
//!
//! Deviations from upstream:
//! - `Deferred<T>`'s `promise` is a shared future of `Result<T, AbortReason>`, so several callers can await it, as
//!   several can await one promise; `T` is `Clone` for that. A deferred dropped unsettled never settles its promise.
//! - `aborted(signal)` resolves with `Err(signal.reason)` once the signal aborts; its `Ok` type is free, so a handler
//!   can return it, as a `Promise<never>` fits any return type.
//! - `eventually()` takes a check returning a `bool` or a `BoxFuture<bool>` ([`Condition`]), the two forms
//!   upstream's `() => boolean | Promise<boolean>` allows. It has no bound of its own, as upstream's, whose hang guard
//!   is the case's timeout (vitest's `testTimeout`, 120 s). libtest has no timeout per case, so `eventually()` keeps
//!   that guard itself: once it has waited 120 s of real time it fails the case with vitest's message, and the panic
//!   hook of `pending_setup.rs` names the waits under way.
//! - `settled(promise)` takes a pinned `MaybeDone` of the future: a Rust future runs only while polled, so `settled`
//!   polls it through the flush, and the caller can await it or take its output afterwards, as a promise keeps its
//!   result.
//! - `openTasks()`'s options are [`OpenTasksOptions`]; `reports` and `infos` are shared vectors the report callback
//!   fills.
//! - `completed()` and `abortedWith()` return `NextTaskState`s.
//! - `aborted_without_reason()` has no upstream helper: it is the `{ status: "terminal", outcome: { status: "aborted" } }`
//!   that upstream tests write inline, with no `reason` key.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{BoxFuture, MaybeDone, Shared};
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_durable::harness::define::define_extension;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AnyTask, Extension, Harness, HarnessModels, HarnessOptions, HarnessSettings,
    HarnessSettingsSource, OnWake, Registry, RegistryListener, RegistryReader, RegistrySnapshot,
    ToolRegistration, Unsubscribe,
};
use pi_durable::types::{NextTaskState, ReportInfo, SetTimer, Storage, TaskOutcome};
use pi_js::AbortReason;
use pi_js::abort::AbortSignal;
use pi_telemetry::TelemetryContext;

use crate::pending::pending_wait;
use crate::pending_setup;
use crate::session_support::{context, flush};

/// The promise of a [`Deferred`].
pub type Promise<T> = Shared<BoxFuture<'static, Result<T, AbortReason>>>;

/// The settling end of a [`Deferred`], taken by the first `resolve` or `reject`.
type Settle<T> = Arc<Mutex<Option<oneshot::Sender<Result<T, AbortReason>>>>>;

pub struct Deferred<T: Clone = ()> {
    pub promise: Promise<T>,
    settle: Settle<T>,
}

impl<T: Clone> Clone for Deferred<T> {
    fn clone(&self) -> Self {
        Self {
            promise: self.promise.clone(),
            settle: self.settle.clone(),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Deferred<T> {
    pub fn resolve(&self, value: T) {
        if let Some(settle) = self.settle.lock().take() {
            let _ = settle.send(Ok(value));
        }
    }

    pub fn reject(&self, error: AbortReason) {
        if let Some(settle) = self.settle.lock().take() {
            let _ = settle.send(Err(error));
        }
    }
}

pub fn deferred<T: Clone + Send + Sync + 'static>() -> Deferred<T> {
    let (sender, receiver) = oneshot::channel::<Result<T, AbortReason>>();
    let promise = async move {
        match receiver.await {
            Ok(outcome) => outcome,
            // Every handle that could settle it is gone: like a promise nobody resolves, it stays pending.
            Err(oneshot::Canceled) => futures::future::pending().await,
        }
    }
    .boxed()
    .shared();
    Deferred {
        promise,
        settle: Arc::new(Mutex::new(Some(sender))),
    }
}

/// Reject with the signal's reason once it aborts; for handlers that block until cancelled.
pub async fn aborted<T>(signal: AbortSignal) -> Result<T, AbortReason> {
    signal.wait().await;
    Err(signal.reason().expect("an aborted signal has a reason"))
}

/// What a check of [`eventually`] returns: whether the condition holds, now or once the future resolves.
pub trait Condition<'a> {
    fn holds(self) -> BoxFuture<'a, bool>;
}

impl<'a> Condition<'a> for bool {
    fn holds(self) -> BoxFuture<'a, bool> {
        futures::future::ready(self).boxed()
    }
}

impl<'a> Condition<'a> for BoxFuture<'a, bool> {
    fn holds(self) -> BoxFuture<'a, bool> {
        self
    }
}

/// The hang guard of a case, vitest's `testTimeout` in upstream's vitest.config.ts.
const TEST_TIMEOUT: Duration = Duration::from_millis(120_000);

/// Flushes macrotask turns until `check` holds; no bound of its own (a count of turns raced the machine's speed under
/// load: the case's timeout is the hang guard, and names this wait).
#[track_caller]
pub fn eventually<'a, C: Condition<'a>>(
    mut check: impl FnMut() -> C + 'a,
) -> impl Future<Output = ()> + 'a {
    let location = std::panic::Location::caller();
    async move {
        pending_setup::setup();
        let _done = pending_wait(|| "eventually".to_owned(), location);
        let started = Instant::now();
        while !check().holds().await {
            if started.elapsed() > TEST_TIMEOUT {
                panic!("Test timed out in {}ms.", TEST_TIMEOUT.as_millis());
            }
            flush().await;
        }
    }
}

/// Whether `promise` has settled after pending work flushes. It is polled through the flush; await it afterwards, or
/// take its output, as the caller's promise keeps running.
pub async fn settled<F: Future>(mut promise: Pin<&mut MaybeDone<F>>) -> bool {
    let done = AtomicBool::new(false);
    let mut flushing = std::pin::pin!(flush());
    std::future::poll_fn(|cx| {
        if promise.as_mut().poll(cx).is_ready() {
            done.store(true, Ordering::SeqCst);
        }
        flushing.as_mut().poll(cx)
    })
    .await;
    done.load(Ordering::SeqCst)
}

/// The options of [`open_tasks`].
#[derive(Default)]
pub struct OpenTasksOptions {
    pub registry: Option<Arc<dyn Registry>>,
    pub now: Option<Arc<dyn Fn() -> f64 + Send + Sync>>,
    pub settings: Option<HarnessSettings>,
    pub on_wake: Option<OnWake>,
    pub set_timer: Option<SetTimer>,
    pub telemetry: Option<Arc<dyn TelemetryContext>>,
}

/// What [`open_tasks`] opened.
pub struct OpenedTasks {
    pub harness: Arc<dyn Harness>,
    pub registry: Arc<dyn Registry>,
    pub reports: Arc<Mutex<Vec<AbortReason>>>,
    pub infos: Arc<Mutex<Vec<ReportInfo>>>,
}

/// Open a Harness whose registry holds `tasks`; failures passed to `onReport` are collected, their infos in `infos`.
pub async fn open_tasks(
    storage: Arc<dyn Storage>,
    tasks: Vec<AnyTask>,
    options: OpenTasksOptions,
) -> Result<OpenedTasks, AbortReason> {
    let registry = options
        .registry
        .unwrap_or_else(create_registry::<ToolRegistration>);
    if !tasks.is_empty() {
        let mut extension = Extension::new("tasks");
        extension.tasks = Some(tasks);
        registry.install(Arc::new(define_extension(extension)))?;
    }
    let reports: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
    let infos: Arc<Mutex<Vec<ReportInfo>>> = Arc::default();
    let (kept_reports, kept_infos) = (reports.clone(), infos.clone());
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: options.telemetry,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry: registry.clone(),
            settings: options.settings.map(HarnessSettingsSource::Settings),
            env: None,
            conversation_created: None,
            now: options.now.map(|now| Arc::new(move || Ok(now())) as _),
            set_timer: options.set_timer,
            on_wake: options.on_wake,
            on_report: Some(Arc::new(move |report| {
                kept_reports.lock().push(report.error);
                kept_infos.lock().push(report.info);
                Ok(())
            })),
            read_only: None,
        },
        &context(),
    )
    .await?;
    Ok(OpenedTasks {
        harness,
        registry,
        reports,
        infos,
    })
}

/// Next state that completes a task with `result`.
pub fn completed<S, R>(result: R) -> NextTaskState<S, R> {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Completed { result },
    }
}

/// Next state that aborts a task with no reason, as upstream's `{ status: "aborted" }`.
pub fn aborted_without_reason<S, R>() -> NextTaskState<S, R> {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Aborted {
            reason: None,
            result: None,
        },
    }
}

/// Next state that aborts a task.
pub fn aborted_with<S, R>(reason: &str) -> NextTaskState<S, R> {
    NextTaskState::Terminal {
        outcome: TaskOutcome::Aborted {
            reason: Some(reason.to_owned()),
            result: None,
        },
    }
}

/// Registry reader that counts live subscriptions.
pub struct CountingReader {
    registry: Arc<dyn Registry>,
    count: Arc<AtomicUsize>,
}

impl CountingReader {
    pub fn subscriptions(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }
}

impl RegistryReader for CountingReader {
    fn snapshot(&self) -> Arc<dyn RegistrySnapshot> {
        self.registry.snapshot()
    }

    fn subscribe(&self, listener: RegistryListener) -> Unsubscribe {
        self.count.fetch_add(1, Ordering::SeqCst);
        let unsubscribe = self.registry.subscribe(listener);
        let active = AtomicBool::new(true);
        let count = self.count.clone();
        Arc::new(move || {
            if !active.swap(false, Ordering::SeqCst) {
                return Ok(());
            }
            count.fetch_sub(1, Ordering::SeqCst);
            unsubscribe()
        })
    }
}

/// Registry reader that counts live subscriptions.
pub fn counting_reader(registry: Arc<dyn Registry>) -> Arc<CountingReader> {
    Arc::new(CountingReader {
        registry,
        count: Arc::default(),
    })
}
