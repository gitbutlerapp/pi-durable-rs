//! - The handle interfaces (`WatchHandle`, `Watchable`, `NativeWatchable`, `NativeWatchHandle`) are traits. Their
//!   `closed` property and `stop()` return futures of the end; `stop()` ends the watch when called, before its future
//!   is polled, as TypeScript chord's does before its promise settles. `Watchable::watch` rejects with an
//!   [`AbortReason`].
//! - A value that is JavaScript's `unknown` (a failure, a listener's rejection) is a [`pi_durable_rs_js::abort::AbortReason`], the
//!   crate's type for any thrown JavaScript value: an error or another value, compared by identity with
//!   `AbortReason::ptr_eq`. `listener_error` always holds an error, as TypeScript chord's `Error` does.
//! - A listener is an async closure returning `Result<(), AbortReason>`; `Err` is a throw or a rejection. Its future
//!   is `Send`, as the watch runs it on a task of its own.
//! - `queueMicrotask` is a [`Spawn`] given at construction ([`Watch::with_spawn`]), which a source sets to its own
//!   event loop, such as a Session's core: deliveries then run there whatever thread starts or feeds the watch. A watch
//!   without one delivers on the tokio runtime of the thread that starts or feeds it, never inline; from a thread with
//!   no runtime it schedules nothing, and what is pending waits for the next `start` or feed from a thread with one. A
//!   delivery task its runtime drops unrun or mid-call (the runtime shut down) gives back only the flag it holds, so
//!   the next feed delivers and a delivery running meanwhile stays the only one. Once the source ended
//!   (`endAfterDelivery`) no feed comes, so a watch without a spawner that has no runtime to deliver the rest on (none
//!   on the thread, or the one it was scheduled on dropped it) delivers it on a thread of its own, as TypeScript
//!   chord's queued microtask always runs. A watch with a spawner that drops the delivery of the rest keeps it pending
//!   and never settles `closed`, as a promise of a stopped event loop. Delivery state sits behind a mutex that is never
//!   held across an await, a callback or a spawn.
//!
//! Delivery invariant: a started watch whose source ended (`ending`) delivers every pending frame and then ends
//! `ended`, unless it ends otherwise first (`stop()`, an abort, `end()`, a throwing listener) or its spawner's event
//! loop stopped. An open watch delivers a pending frame once it is started and fed or started from a thread with a
//! runtime or a spawner. These are the transitions of `scheduled`, `running`, `ending` and the pending frames, and why
//! each keeps the invariant (the next change to delivery checks against this list):
//! - Feed: adds frames while open, then claims `scheduled` if the watch is started, nothing is scheduled or running,
//!   and something can run the delivery. A scheduled or running delivery takes the new frames: a drain loops until
//!   nothing is pending and checks for frames under the lock that clears `running`. Without a spawner and a runtime
//!   the frames wait for the next feed or start, or for `endAfterDelivery`, which then delivers them.
//! - Start: sets `started` and claims a delivery as a feed does, so frames fed before it are delivered.
//! - `endAfterDelivery`: sets `ending`. With nothing pending and no call running it ends the watch at once. A running
//!   drain delivers the rest and ends the watch when it finds nothing pending. A scheduled delivery does the same when
//!   it runs, and if its runtime drops it, its claim's drop delivers the rest (below). Else it claims a delivery
//!   itself, on a thread of its own when the watch has no spawner and the thread no runtime. Unstarted, `start`
//!   claims it, the same way.
//! - Drain start: the task gives back `scheduled`, then claims `running` unless a drain runs (that drain delivers
//!   what is pending) or the watch ended.
//! - Drain end: under one lock, finds nothing pending, clears `running`, and ends the watch if `ending` is set. A
//!   listener's throw ends the watch.
//! - Claim drop before the drain runs (`scheduled`) or during a call (`running`): clears only the flag the task
//!   holds, so a drain that runs meanwhile stays the only one and delivers what is pending. With `ending` set, no call
//!   running and nothing scheduled: nothing pending ends the watch; frames pending are delivered on a thread of its
//!   own for a watch without a spawner, as no feed comes to claim them. A claim of that thread does not do this again: its
//!   task drops early only if the thread or its runtime could not start, or the listener panicked. Without `ending`, the next feed or start claims a delivery.
//! - `Watch` and `NativeWatch` are cheap handles to one shared watch (`Clone`); the abstract `WatchLifecycle` is a
//!   struct generic over the pending frames of each kind (`Frames`).
//! - `Watch<T>` needs `T: Into<Json>` for the root replacement `[["r", value]]`, where TypeScript chord casts the
//!   value. A value call's `ops` is an `Arc<[Op]>`, so a lone frame's call reaches the listener with the very ops the
//!   source made (identity is `Arc::ptr_eq`). The lone call is kept as its parts, the newest value and the batch,
//!   instead of as one object.
//! - `NativeWatch` keeps its pending values in a `VecDeque`, which takes a backlog in constant time per value and frees
//!   taken slots at once, what TypeScript chord's array with a read index does by hand.
//! - The abort listener holds the watch weakly, so a watch nothing references is freed although its signal lives on.
//! - `start` and `observeAbort` return [`WatchError`] where TypeScript chord throws.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_durable_rs_js::abort::{AbortListenerId, AbortReason, AbortSignal};
use serde::{Serialize, Serializer};

use crate::context::{Context, without_abort_signal};
use crate::delta::{Json, Op, PendingOps, PendingTake};

/// Terminal result of one watch, tagged by `kind`. A watch ends only for good; a failure its source recovers from is a
/// `failed` call ([`WatchCall`]), and the watch stays open.
///
/// - `stopped`: `stop()` was called.
/// - `aborted`: the context the watch was acquired with was aborted.
/// - `ended`: the source closed (its owner ended or closed).
/// - `listener_error`: the listener threw or rejected with `error`.
/// - `failed`: the source failed for good with `error`.
#[derive(Debug, Clone)]
pub enum WatchEnd {
    Stopped,
    Aborted,
    Ended,
    /// Always an error: a rejection with another value is wrapped in a [`PlainError`].
    ListenerError {
        error: AbortReason,
    },
    Failed {
        error: AbortReason,
    },
}

impl WatchEnd {
    /// The `kind` tag.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::Aborted => "aborted",
            Self::Ended => "ended",
            Self::ListenerError { .. } => "listener_error",
            Self::Failed { .. } => "failed",
        }
    }
}

/// Ends are equal by kind, and errors by identity.
impl PartialEq for WatchEnd {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::ListenerError { error: left }, Self::ListenerError { error: right })
            | (Self::Failed { error: left }, Self::Failed { error: right }) => left.ptr_eq(right),
            _ => {
                self.kind() == other.kind()
                    && !matches!(self, Self::ListenerError { .. } | Self::Failed { .. })
            }
        }
    }
}

/// One call of a JSON watch's listener, and one frame a source hands its watch, tagged by `kind`:
///
/// - `value`: the newest value, the ops that turn the previous value into it, and whether the document the watch
///   follows was retired since the previous value call. A retirement does not end the watch: `value` is then what the
///   address shows after it (the source decides; a Durable document keeps the last value the watch was given, with no
///   ops), and a document created there later arrives as `[["r", value]]`, possibly in the same call.
/// - `failed`: the source cannot compute its value now, with `error`; the watch stays open, and the next value arrives
///   as `[["r", value]]`. `WatchHandle.value` keeps the last value.
///
/// Plain data: the frame's context is the listener's second argument, never part of the call.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum WatchCall<T> {
    Value {
        value: T,
        ops: Arc<[Op]>,
        retired: bool,
    },
    Failed {
        #[serde(serialize_with = "serialize_unknown")]
        error: AbortReason,
    },
}

/// One call of a native watch's listener: the new value, or a failure its source may recover from, as in
/// [`WatchCall`].
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum NativeWatchCall<T> {
    Value {
        value: T,
    },
    Failed {
        #[serde(serialize_with = "serialize_unknown")]
        error: AbortReason,
    },
}

/// `JSON.stringify` of a thrown value: an error has no enumerable own properties (`{}`), a string is itself.
fn serialize_unknown<S: Serializer>(error: &AbortReason, serializer: S) -> Result<S::Ok, S::Error> {
    if let Some(text) = error.downcast_ref::<String>() {
        return serializer.serialize_str(text);
    }
    if let Some(text) = error.downcast_ref::<&str>() {
        return serializer.serialize_str(text);
    }
    serializer
        .serialize_map(Some(0))
        .and_then(serde::ser::SerializeMap::end)
}

/// The listener a watch calls, one call at a time. `Err` is a throw or a rejection.
pub type Listener<C> =
    Arc<dyn Fn(C, Context) -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync>;

/// A future of a watch's end.
pub type Closed = BoxFuture<'static, WatchEnd>;

/// TypeScript chord's `queueMicrotask`, which runs a watch's deliveries on the source's event loop. It may drop a task
/// it cannot run (its event loop stopped); the watch then takes the next feed as a new delivery.
pub type Spawn = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Serialized observation of an immutable value: one listener call at a time; changes made meanwhile arrive folded into
/// the next call.
pub trait WatchHandle<T>: Send + Sync {
    /// Acquisition revision before start; latest delivered immutable revision afterward (a `failed` call keeps it).
    fn value(&self) -> T;
    /// Install the sole asynchronous listener. Never invokes it inline.
    fn start(&self, listener: Listener<WatchCall<T>>) -> Result<(), WatchError>;
    /// Idempotently stop future callbacks and return this watch's terminal result.
    fn stop(&self) -> Closed;
    /// Settle when the watch terminates; an already-running callback remains caller-owned.
    fn closed(&self) -> Closed;
}

/// A value that changes and can be watched: documents, derives, members of references. Values are immutable by
/// convention (JSON for state); each watch starts at the current value and then gets the changes, folded while its
/// listener is busy.
#[async_trait::async_trait]
pub trait Watchable<T>: Send + Sync {
    /// The current value.
    fn value(&self) -> T;
    /// A watch holding the current value, then its changes; aborting the context ends it. A member or derive with no
    /// value to start at (none yet, or a failure before its first) is waited for, through failures: the watch rejects
    /// only when the source ends or the context aborts first. A reference member's direct keyed open rejects with the
    /// failure instead.
    async fn watch(&self, context: &Context) -> Result<Arc<dyn WatchHandle<T>>, AbortReason>;
}

/// An in-process value that changes and can be watched (it may hold anything, errors and functions included): a change
/// is a new value by identity, delivered without ops. A value lost after the watch had one (a registry whose provider
/// went, or whose composition a reload retired) is one `failed` call, and the next value comes whatever its identity;
/// the watch's `value` keeps the last value delivered for as long as the handle is kept, stopped or not.
#[async_trait::async_trait]
pub trait NativeWatchable<T>: Send + Sync {
    /// The current value.
    fn value(&self) -> T;
    /// A watch holding the current value, then one frame per new value; aborting the context ends it. A failure with
    /// no last value to start at (a registry whose first `compose` failed) rejects with it: a native source is not
    /// waited for.
    async fn watch(&self, context: &Context) -> Result<Arc<dyn NativeWatchHandle<T>>, AbortReason>;
}

/// Serialized observation of an in-process value: as [`WatchHandle`], but each new value is its own call, in order,
/// without ops.
pub trait NativeWatchHandle<T>: Send + Sync {
    /// Acquisition value before start; latest delivered value afterward (a `failed` call keeps it).
    fn value(&self) -> T;
    /// Install the sole asynchronous listener. Never invokes it inline.
    fn start(&self, listener: Listener<NativeWatchCall<T>>) -> Result<(), WatchError>;
    /// Idempotently stop future callbacks and return this watch's terminal result.
    fn stop(&self) -> Closed;
    /// Settle when the watch terminates; an already-running callback remains caller-owned.
    fn closed(&self) -> Closed;
}

/// What TypeScript chord throws from `start` and `observeAbort`, with its messages.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WatchError {
    #[error("Watch is already started")]
    AlreadyStarted,
    #[error("Watch is stopped")]
    Stopped,
    #[error("Watch abort is already installed")]
    AbortAlreadyInstalled,
}

/// `new Error(String(error))`: what a listener's rejection with a value that is no error becomes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct PlainError {
    pub message: String,
}

/// The source's `detach`: called once, on termination.
type Detach = Box<dyn FnOnce() + Send>;

/// The source's `report`: gets a listener's throw, which also ends the watch.
type Report = Box<dyn FnOnce(AbortReason) + Send>;

/// The calls of both watch kinds: a value call updates the watch's value.
trait FramesCall<T> {
    fn value(&self) -> Option<&T>;
}

impl<T> FramesCall<T> for WatchCall<T> {
    fn value(&self) -> Option<&T> {
        match self {
            Self::Value { value, .. } => Some(value),
            Self::Failed { .. } => None,
        }
    }
}

impl<T> FramesCall<T> for NativeWatchCall<T> {
    fn value(&self) -> Option<&T> {
        match self {
            Self::Value { value } => Some(value),
            Self::Failed { .. } => None,
        }
    }
}

/// What each watch kind keeps pending: TypeScript chord's abstract members of `WatchLifecycle`. Each call is kept apart
/// from its frame's context, so the call a listener gets carries nothing but its data.
trait Frames<T>: Send + 'static {
    type Call: FramesCall<T> + Send + 'static;

    /// The context of the newest frame the next call covers, or `None` when nothing is pending.
    fn pending_context(&self) -> Option<&Context>;

    /// Take the next call; called only while something is pending.
    fn next(&mut self) -> Self::Call;

    /// Drop everything pending and every reference into the source; called once, on termination.
    fn release(&mut self);
}

/// The lifecycle both handles share: serialized delivery and termination. A source feeds it and ends it explicitly;
/// termination drops every reference the watch holds into its source, so a stopped watch that is still referenced
/// keeps nothing but its last value alive.
struct WatchLifecycle<T, F: Frames<T>> {
    state: Mutex<LifecycleState<T, F>>,
    closed: tokio::sync::watch::Sender<Option<WatchEnd>>,
    /// Where deliveries run; `None`: on the runtime of the thread that schedules them.
    spawn: Option<Spawn>,
    /// Tests only: called once by the next delivery task between giving back `scheduled` and claiming `running`.
    #[cfg(test)]
    before_drain: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct LifecycleState<T, F: Frames<T>> {
    detach: Option<Detach>,
    report: Option<Report>,
    value: T,
    listener: Option<Listener<F::Call>>,
    started: bool,
    scheduled: bool,
    running: bool,
    /// Set by `end_after_delivery()`: the source sends nothing more; the watch ends `ended` once it delivered the rest.
    ending: bool,
    /// Set once, by `terminate()`.
    end: Option<WatchEnd>,
    abort: Option<(AbortSignal, AbortListenerId)>,
    frames: F,
}

impl<T, F: Frames<T>> LifecycleState<T, F> {
    /// Whether the watch still takes frames: it has not ended, and its source has not ended.
    fn open(&self) -> bool {
        self.end.is_none() && !self.ending
    }
}

/// What a termination hands back to run outside the lock: the source's detach and the abort listener to remove.
struct Terminated {
    detach: Option<Detach>,
    abort: Option<(AbortSignal, AbortListenerId)>,
}

impl<T, F> WatchLifecycle<T, F>
where
    T: Clone + Send + 'static,
    F: Frames<T>,
{
    fn new(value: T, detach: Detach, report: Report, frames: F, spawn: Option<Spawn>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(LifecycleState {
                detach: Some(detach),
                report: Some(report),
                value,
                listener: None,
                started: false,
                scheduled: false,
                running: false,
                ending: false,
                end: None,
                abort: None,
                frames,
            }),
            closed: tokio::sync::watch::channel(None).0,
            spawn,
            #[cfg(test)]
            before_drain: Mutex::new(None),
        })
    }

    fn value(&self) -> T {
        self.state.lock().value.clone()
    }

    fn closed(&self) -> Closed {
        let mut closed = self.closed.subscribe();
        Box::pin(async move {
            let end = match closed.wait_for(Option::is_some).await {
                Ok(end) => end.clone(),
                Err(_) => None,
            };
            match end {
                Some(end) => end,
                // The watch was dropped without ending: like a promise nothing settles, this never resolves.
                None => std::future::pending().await,
            }
        })
    }

    fn start(self: &Arc<Self>, listener: Listener<F::Call>) -> Result<(), WatchError> {
        let mut state = self.state.lock();
        if state.started {
            return Err(WatchError::AlreadyStarted);
        }
        if state.end.is_some() {
            return Err(WatchError::Stopped);
        }
        state.started = true;
        state.listener = Some(listener);
        let runner = self.schedule(&mut state);
        drop(state);
        if let Some(runner) = runner {
            self.spawn_drain(runner);
        }
        Ok(())
    }

    fn stop(self: &Arc<Self>) -> Closed {
        self.terminate(WatchEnd::Stopped);
        self.closed()
    }

    /// End the watch `aborted` when `signal` aborts; installed once.
    fn observe_abort(self: &Arc<Self>, signal: &AbortSignal) -> Result<(), WatchError> {
        {
            let state = self.state.lock();
            if state.abort.is_some() {
                return Err(WatchError::AbortAlreadyInstalled);
            }
            if state.end.is_some() {
                return Ok(());
            }
        }
        // The listener keeps the watch, as TypeScript chord's does, until the abort fires or the watch's end removes
        // it.
        let watch = self.clone();
        let id = signal.add_abort_listener(move || watch.abort());
        {
            let mut state = self.state.lock();
            if state.end.is_none() {
                state.abort = Some((signal.clone(), id));
            } else {
                // Another thread ended the watch since the check above, so its end removed no listener.
                drop(state);
                signal.remove_abort_listener(id);
                return Ok(());
            }
        }
        if signal.aborted() {
            self.abort();
        }
        Ok(())
    }

    /// End the watch `aborted`: its acquisition context was aborted.
    fn abort(self: &Arc<Self>) {
        self.terminate(WatchEnd::Aborted);
    }

    /// End the watch with `end` at once, dropping what is pending: the source closed (`ended`), or failed for good
    /// (`failed`). A failure the source may recover from is a `failed` call instead (`fail()`).
    fn end(self: &Arc<Self>, end: WatchEnd) {
        self.terminate(end);
    }

    /// The source sends nothing more after its last frames, such as a retirement: take no more frames, deliver what is
    /// pending, then end `ended`, after the running call returns, if one runs. Until then the watch stays attached, so
    /// `end()`, `stop()`, an abort, and a throwing listener still end it first; a watch never started keeps what is
    /// pending until one of them or `start()`.
    fn end_after_delivery(self: &Arc<Self>) {
        let mut state = self.state.lock();
        if state.end.is_some() || state.ending {
            return;
        }
        state.ending = true;
        if !state.running && state.frames.pending_context().is_none() {
            let terminated = self.terminate_locked(&mut state, WatchEnd::Ended);
            drop(state);
            self.finish(terminated, WatchEnd::Ended);
            return;
        }
        // TypeScript chord's feed always queued a delivery of what is pending. Here none may be: a feed from a thread
        // with no runtime schedules none, and a delivery its runtime dropped gave its claim back. So the rest is
        // scheduled here, and the drain that delivers it ends the watch.
        let runner = self.schedule(&mut state);
        drop(state);
        if let Some(runner) = runner {
            self.spawn_drain(runner);
        }
    }

    /// Feed the pending frames under the lock, then deliver them once started, never inline. Once the source ended
    /// (`end_after_delivery()`) the watch takes no frames, but a feed still schedules the delivery of the rest, if none
    /// is scheduled, as a feed on a runtime does for what a feed without one left pending.
    fn feed(self: &Arc<Self>, feed: impl FnOnce(&mut F)) {
        let mut state = self.state.lock();
        if state.end.is_some() {
            return;
        }
        if state.open() {
            feed(&mut state.frames);
        }
        let runner = self.schedule(&mut state);
        drop(state);
        if let Some(runner) = runner {
            self.spawn_drain(runner);
        }
    }

    /// Claim the next delivery of a started watch under the lock: where the caller spawns it ([`Self::spawn_drain`])
    /// once it released the lock, as a spawner may drop the task at once, which takes the lock.
    fn schedule(&self, state: &mut LifecycleState<T, F>) -> Option<Runner> {
        if !state.started || state.scheduled || state.running || state.end.is_some() {
            return None;
        }
        let runner = if self.spawn.is_some() || tokio::runtime::Handle::try_current().is_ok() {
            Runner::Spawn
        } else if state.ending {
            // No feed comes after the source ended, so nothing else would deliver the rest.
            Runner::OwnThread
        } else {
            // Without a spawner and a runtime nothing could run the delivery; the next start or feed on a runtime
            // does, or `end_after_delivery`.
            return None;
        };
        state.scheduled = true;
        Some(runner)
    }

    /// Spawn the delivery [`Self::schedule`] claimed. A task dropped before it ends gives back the flag it holds: its
    /// `scheduled` until it runs, then the `running` its drain set, if it set it.
    fn spawn_drain(self: &Arc<Self>, runner: Runner) {
        let claim = DrainClaim {
            watch: self.clone(),
            held: Held::Scheduled,
            own_thread: matches!(runner, Runner::OwnThread),
        };
        let task = async move {
            let mut claim = claim;
            {
                let mut state = claim.watch.state.lock();
                state.scheduled = false;
                claim.held = Held::Nothing;
            }
            let watch = claim.watch.clone();
            #[cfg(test)]
            {
                let before_drain = watch.before_drain.lock().take();
                if let Some(before_drain) = before_drain {
                    before_drain();
                }
            }
            watch.drain(&mut claim.held).await;
        }
        .boxed();
        if let Runner::OwnThread = runner {
            // A thread or runtime that cannot start drops the task, which gives the claim back.
            let _ = std::thread::Builder::new()
                .name("watch-delivery".to_owned())
                .spawn(move || {
                    if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        runtime.block_on(task);
                    }
                });
            return;
        }
        match &self.spawn {
            Some(spawn) => spawn(task),
            None => match tokio::runtime::Handle::try_current() {
                Ok(runtime) => drop(runtime.spawn(task)),
                // Dropping the task gives the claim back.
                Err(_) => drop(task),
            },
        }
    }

    /// Deliver until nothing is pending; what arrives during a call is taken after it returns. A watch whose source
    /// ended ends once it delivered the rest and its last call returned. `held` tracks whether this drain holds
    /// `running`, for its task's [`DrainClaim`].
    async fn drain(self: &Arc<Self>, held: &mut Held) {
        {
            let mut state = self.state.lock();
            if state.running || state.end.is_some() || !state.started {
                return;
            }
            state.running = true;
            *held = Held::Running;
        }
        loop {
            let (listener, call, frame_context) = {
                let mut state = self.state.lock();
                // Every way out that leaves the watch open clears `running` under the lock that found nothing to do,
                // so a frame fed meanwhile schedules a new drain.
                let listener = match &state.listener {
                    Some(listener) if state.end.is_none() => listener.clone(),
                    _ => {
                        state.running = false;
                        *held = Held::Nothing;
                        return;
                    }
                };
                let Some(frame_context) = state.frames.pending_context().cloned() else {
                    state.running = false;
                    *held = Held::Nothing;
                    if state.ending {
                        let terminated = self.terminate_locked(&mut state, WatchEnd::Ended);
                        drop(state);
                        self.finish(terminated, WatchEnd::Ended);
                    }
                    return;
                };
                let call = state.frames.next();
                if let Some(value) = call.value() {
                    state.value = value.clone();
                }
                (listener, call, frame_context)
            };
            let result = listener(call, without_abort_signal(&frame_context)).await;
            drop(listener);
            if let Err(error) = result {
                let report = {
                    let mut state = self.state.lock();
                    if state.end.is_some() {
                        None
                    } else {
                        Some(state.report.take())
                    }
                };
                if let Some(report) = report {
                    if let Some(report) = report {
                        report(error.clone());
                    }
                    self.terminate(WatchEnd::ListenerError {
                        error: to_error(error),
                    });
                }
                self.state.lock().running = false;
                *held = Held::Nothing;
                return;
            }
        }
    }

    /// End the watch, once: detach, drop what is pending and every reference into the source, and settle `closed`. A
    /// callback already running keeps running.
    fn terminate(self: &Arc<Self>, end: WatchEnd) {
        let mut state = self.state.lock();
        if state.end.is_some() {
            return;
        }
        let terminated = self.terminate_locked(&mut state, end.clone());
        drop(state);
        self.finish(terminated, end);
    }

    /// The part of `terminate` that runs under the lock; the caller checked that the watch has not ended.
    fn terminate_locked(&self, state: &mut LifecycleState<T, F>, end: WatchEnd) -> Terminated {
        state.end = Some(end);
        state.report = None;
        state.listener = None;
        state.frames.release();
        Terminated {
            detach: state.detach.take(),
            abort: state.abort.take(),
        }
    }

    /// The part of `terminate` that runs outside the lock, as it calls into the signal and the source.
    fn finish(&self, terminated: Terminated, end: WatchEnd) {
        if let Some((signal, id)) = terminated.abort {
            signal.remove_abort_listener(id);
        }
        if let Some(detach) = terminated.detach {
            detach();
        }
        self.closed.send_replace(Some(end));
    }
}

/// Where a claimed delivery runs.
enum Runner {
    /// On the watch's spawner, else on the current runtime.
    Spawn,
    /// On a thread of its own, with a runtime of its own: the rest of a watch whose source ended, when nothing else
    /// can run it.
    OwnThread,
}

/// Which of its watch's flags a delivery task holds.
enum Held {
    /// `scheduled`, from the claim until the task runs.
    Scheduled,
    /// `running`, from its drain's start until the drain gives it back.
    Running,
    Nothing,
}

/// A delivery task's hold on its watch's `scheduled` or `running` flag. A task its runtime drops before it ends (the
/// runtime shut down, or the spawner could not run it) clears the flag it holds and only that one, so the next start or
/// feed schedules a delivery again, and a delivery that runs meanwhile keeps its own: one listener call at a time.
struct DrainClaim<T, F>
where
    T: Clone + Send + 'static,
    F: Frames<T>,
{
    watch: Arc<WatchLifecycle<T, F>>,
    held: Held,
    /// The task runs on a thread of its own ([`Runner::OwnThread`]); its drop starts no other.
    own_thread: bool,
}

impl<T, F> Drop for DrainClaim<T, F>
where
    T: Clone + Send + 'static,
    F: Frames<T>,
{
    fn drop(&mut self) {
        let mut state = match self.held {
            Held::Nothing => return,
            Held::Scheduled => {
                let mut state = self.watch.state.lock();
                state.scheduled = false;
                state
            }
            Held::Running => {
                let mut state = self.watch.state.lock();
                state.running = false;
                state
            }
        };
        if state.end.is_some() || !state.ending || state.running || state.scheduled {
            return;
        }
        // A watch whose source ended ends once nothing is pending and no call runs, as the drain that is gone would
        // have ended it after its last call.
        if state.frames.pending_context().is_none() {
            let terminated = self.watch.terminate_locked(&mut state, WatchEnd::Ended);
            drop(state);
            self.watch.finish(terminated, WatchEnd::Ended);
            return;
        }
        // Frames are pending and no feed comes to claim their delivery. The runtime that dropped this task is shutting
        // down, so the rest goes to a thread of its own. A spawner's event loop that dropped it stopped: the rest stays
        // pending, as a promise of a stopped event loop.
        if self.watch.spawn.is_none() && !self.own_thread && state.started {
            state.scheduled = true;
            drop(state);
            self.watch.spawn_drain(Runner::OwnThread);
        }
    }
}

fn to_error(error: AbortReason) -> AbortReason {
    if error.is_error() {
        return error;
    }
    AbortReason::error(PlainError {
        message: error.to_string(),
    })
}

/// A listener from an async closure.
fn listener<C, L, Fut>(listener: L) -> Listener<C>
where
    L: Fn(C, Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), AbortReason>> + Send + 'static,
{
    Arc::new(move |call, context| Box::pin(listener(call, context)))
}

/// The pending frames of a JSON watch.
struct JsonFrames<T> {
    ops: PendingOps,
    /// The source's call while it is the only frame pending, as its ops and retirement (its value is the newest
    /// value): the call passes them on, with no allocation. A second frame drops it, so its ops stay only as long as
    /// `PendingOps` keeps them (folded, or dropped by an overflow).
    lone: Option<(Arc<[Op]>, bool)>,
    /// The newest frame's value and context, while a call is pending; the context also marks that one is.
    newest_value: Option<T>,
    newest_context: Option<Context>,
    /// A pending frame was a retirement.
    retired: bool,
    /// The newest frame was a failure: the next call is this.
    failure: Option<AbortReason>,
    /// A failure came after the last value call: the next value call replaces the root, and ops are not kept.
    replace: bool,
}

impl<T> JsonFrames<T> {
    fn new() -> Self {
        Self {
            ops: PendingOps::new(),
            lone: None,
            newest_value: None,
            newest_context: None,
            retired: false,
            failure: None,
            replace: false,
        }
    }

    fn advance(&mut self, value: T, ops: Arc<[Op]>, retired: bool, context: Context) {
        if self.replace {
            self.failure = None;
        } else {
            self.ops.push(&ops);
            self.lone = if self.newest_context.is_none() {
                Some((ops, retired))
            } else {
                None
            };
        }
        self.newest_value = Some(value);
        self.newest_context = Some(context);
        if retired {
            self.retired = true;
        }
    }

    fn fail(&mut self, error: AbortReason, context: Context) {
        self.ops.take();
        self.lone = None;
        self.newest_value = None;
        self.failure = Some(error);
        self.newest_context = Some(context);
        self.replace = true;
    }

    /// The pending failure, or the value after one as a root replacement (no ops were kept since the failure).
    fn next_after_failure(&mut self) -> WatchCall<T>
    where
        T: Clone + Into<Json>,
    {
        self.newest_context = None;
        if let Some(error) = self.failure.take() {
            return WatchCall::Failed { error };
        }
        let value = self
            .newest_value
            .take()
            .expect("a pending value call has a value");
        let retired = std::mem::take(&mut self.retired);
        self.replace = false;
        let ops: Arc<[Op]> = Arc::from([Op::Replace(value.clone().into())]);
        WatchCall::Value {
            value,
            ops,
            retired,
        }
    }
}

impl<T> Frames<T> for JsonFrames<T>
where
    T: Clone + Into<Json> + Send + 'static,
{
    type Call = WatchCall<T>;

    fn pending_context(&self) -> Option<&Context> {
        self.newest_context.as_ref()
    }

    fn next(&mut self) -> WatchCall<T> {
        // After a failure the call is that failure, or the value after it; otherwise one field read decides.
        if self.replace {
            return self.next_after_failure();
        }
        let lone = self.lone.take();
        // Set with the context, which says a frame is pending.
        let value = self
            .newest_value
            .take()
            .expect("a pending value call has a value");
        let batch = self.ops.take();
        let retired = std::mem::take(&mut self.retired);
        self.newest_context = None;
        // One frame never folds or overflows: its call is the listener's.
        if let Some((ops, retired)) = lone {
            return WatchCall::Value {
                value,
                ops,
                retired,
            };
        }
        let ops = match batch {
            PendingTake::Ops(ops) => ops,
            PendingTake::Replace => Arc::from([Op::Replace(value.clone().into())]),
        };
        WatchCall::Value {
            value,
            ops,
            retired,
        }
    }

    fn release(&mut self) {
        self.ops.take();
        self.lone = None;
        self.newest_value = None;
        self.newest_context = None;
        self.retired = false;
        self.failure = None;
        self.replace = false;
    }
}

/// The watch handle of a JSON source. Frames that arrive before `start()` or while the listener runs wait in one
/// `PendingOps` queue; the next call gets the newest value, the folded ops of every frame since the previous call (or
/// `[["r", newest]]` after the queue overflowed), `retired` when any of them was a retirement, and the newest frame's
/// context. A frame delivered alone is passed on as the source made it. A failure (`fail()`) drops the pending frames
/// and waits as one `failed` call; a value after it replaces it, and the first value call after a failure is
/// `[["r", value]]`. `detach` unsubscribes it from its source on termination; `report` gets a listener's throw, which
/// also ends the watch.
pub struct Watch<T>
where
    T: Clone + Into<Json> + Send + 'static,
{
    lifecycle: Arc<WatchLifecycle<T, JsonFrames<T>>>,
}

impl<T> Clone for Watch<T>
where
    T: Clone + Into<Json> + Send + 'static,
{
    fn clone(&self) -> Self {
        Self {
            lifecycle: self.lifecycle.clone(),
        }
    }
}

impl<T> Watch<T>
where
    T: Clone + Into<Json> + Send + 'static,
{
    pub fn new(
        value: T,
        detach: impl FnOnce() + Send + 'static,
        report: impl FnOnce(AbortReason) + Send + 'static,
    ) -> Self {
        Self::create(value, detach, report, None)
    }

    /// A watch whose deliveries `spawn` runs, such as on its source's event loop, whatever thread starts or
    /// feeds it.
    pub fn with_spawn(
        value: T,
        detach: impl FnOnce() + Send + 'static,
        report: impl FnOnce(AbortReason) + Send + 'static,
        spawn: Spawn,
    ) -> Self {
        Self::create(value, detach, report, Some(spawn))
    }

    fn create(
        value: T,
        detach: impl FnOnce() + Send + 'static,
        report: impl FnOnce(AbortReason) + Send + 'static,
        spawn: Option<Spawn>,
    ) -> Self {
        Self {
            lifecycle: WatchLifecycle::new(
                value,
                Box::new(detach),
                Box::new(report),
                JsonFrames::new(),
                spawn,
            ),
        }
    }

    /// Whether both handles are the same watch.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.lifecycle, &other.lifecycle)
    }

    pub fn value(&self) -> T {
        self.lifecycle.value()
    }

    pub fn closed(&self) -> Closed {
        self.lifecycle.closed()
    }

    /// Install the sole asynchronous listener. Never invokes it inline.
    pub fn start<L, Fut>(&self, listener: L) -> Result<(), WatchError>
    where
        L: Fn(WatchCall<T>, Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), AbortReason>> + Send + 'static,
    {
        self.lifecycle.start(self::listener(listener))
    }

    pub fn stop(&self) -> Closed {
        self.lifecycle.stop()
    }

    /// End the watch `aborted` when `signal` aborts; installed once.
    pub fn observe_abort(&self, signal: &AbortSignal) -> Result<(), WatchError> {
        self.lifecycle.observe_abort(signal)
    }

    /// End the watch `aborted`: its acquisition context was aborted.
    pub fn abort(&self) {
        self.lifecycle.abort();
    }

    /// End the watch with `end` at once, dropping what is pending: the source closed (`ended`), or failed for good
    /// (`failed`). A failure the source may recover from is a `failed` call instead (`fail()`).
    pub fn end(&self, end: WatchEnd) {
        self.lifecycle.end(end);
    }

    /// The source sends nothing more after its last frames: deliver what is pending, then end `ended`.
    pub fn end_after_delivery(&self) {
        self.lifecycle.end_after_delivery();
    }

    /// Queue the frame `call`. A value's ops turn the previous value into it, and `retired` says the document the
    /// watch follows was retired, which the next value call reports however many frames it folds; a failure is
    /// `fail()`.
    pub fn advance(&self, call: WatchCall<T>, context: &Context) {
        match call {
            WatchCall::Failed { error } => self.fail(error, context),
            WatchCall::Value {
                value,
                ops,
                retired,
            } => self.lifecycle.feed(|frames| {
                frames.advance(value, ops, retired, context.clone());
            }),
        }
    }

    /// Queue a failure the source may recover from: the pending frames are dropped (`value` keeps the last delivered
    /// value), the listener gets `{ kind: "failed", error }`, and the next value arrives as `[["r", value]]`.
    pub fn fail(&self, error: AbortReason, context: &Context) {
        self.lifecycle.feed(|frames| {
            frames.fail(error, context.clone());
        });
    }
}

impl<T> WatchHandle<T> for Watch<T>
where
    T: Clone + Into<Json> + Send + 'static,
{
    fn value(&self) -> T {
        self.lifecycle.value()
    }

    fn start(&self, listener: Listener<WatchCall<T>>) -> Result<(), WatchError> {
        self.lifecycle.start(listener)
    }

    fn stop(&self) -> Closed {
        self.lifecycle.stop()
    }

    fn closed(&self) -> Closed {
        self.lifecycle.closed()
    }
}

/// Maximum values retained behind one unavailable native watch listener.
const MAX_PENDING_NATIVE_VALUES: usize = 100;

/// `replace` of a [`NativeWatch`]: the value its pending values collapse to.
pub type Replace<T> = Box<dyn Fn() -> T + Send>;

/// The pending frames of a native watch.
struct NativeFrames<T> {
    /// Pending values in order, each with its frame's context.
    pending: VecDeque<(T, Context)>,
    replace: Option<Replace<T>>,
    /// A pending failure and its frame's context; nothing else is pending meanwhile.
    failure: Option<(AbortReason, Context)>,
}

impl<T> NativeFrames<T> {
    fn advance(&mut self, value: T, context: Context) {
        self.failure = None;
        if self.pending.len() < MAX_PENDING_NATIVE_VALUES {
            self.pending.push_back((value, context));
        } else {
            self.pending.clear();
            let value = match &self.replace {
                Some(replace) => replace(),
                None => value,
            };
            self.pending.push_back((value, context));
        }
    }

    fn fail(&mut self, error: AbortReason, context: Context) {
        self.pending.clear();
        self.failure = Some((error, context));
    }
}

impl<T: Send + 'static> Frames<T> for NativeFrames<T> {
    type Call = NativeWatchCall<T>;

    fn pending_context(&self) -> Option<&Context> {
        match &self.failure {
            Some((_, context)) => Some(context),
            None => self.pending.front().map(|(_, context)| context),
        }
    }

    fn next(&mut self) -> NativeWatchCall<T> {
        if let Some((error, _)) = self.failure.take() {
            return NativeWatchCall::Failed { error };
        }
        let (value, _) = self
            .pending
            .pop_front()
            .expect("a pending native call has a value");
        NativeWatchCall::Value { value }
    }

    fn release(&mut self) {
        self.pending = VecDeque::new();
        self.replace = None;
        self.failure = None;
    }
}

/// The watch handle of a native source: every value in order, one call each; past 100 pending values they collapse to
/// one, `replace()` or by default the newest value. A failure (`fail()`) drops the pending values and waits as one
/// `failed` call; a value after it replaces it. `detach` and `report` as for [`Watch`].
pub struct NativeWatch<T>
where
    T: Clone + Send + 'static,
{
    lifecycle: Arc<WatchLifecycle<T, NativeFrames<T>>>,
}

impl<T> Clone for NativeWatch<T>
where
    T: Clone + Send + 'static,
{
    fn clone(&self) -> Self {
        Self {
            lifecycle: self.lifecycle.clone(),
        }
    }
}

impl<T> NativeWatch<T>
where
    T: Clone + Send + 'static,
{
    pub fn new(
        value: T,
        detach: impl FnOnce() + Send + 'static,
        report: impl FnOnce(AbortReason) + Send + 'static,
        replace: Option<Replace<T>>,
    ) -> Self {
        let frames = NativeFrames {
            pending: VecDeque::new(),
            replace,
            failure: None,
        };
        Self {
            lifecycle: WatchLifecycle::new(value, Box::new(detach), Box::new(report), frames, None),
        }
    }

    /// Whether both handles are the same watch.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.lifecycle, &other.lifecycle)
    }

    pub fn value(&self) -> T {
        self.lifecycle.value()
    }

    pub fn closed(&self) -> Closed {
        self.lifecycle.closed()
    }

    /// Install the sole asynchronous listener. Never invokes it inline.
    pub fn start<L, Fut>(&self, listener: L) -> Result<(), WatchError>
    where
        L: Fn(NativeWatchCall<T>, Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), AbortReason>> + Send + 'static,
    {
        self.lifecycle.start(self::listener(listener))
    }

    pub fn stop(&self) -> Closed {
        self.lifecycle.stop()
    }

    /// End the watch `aborted` when `signal` aborts; installed once.
    pub fn observe_abort(&self, signal: &AbortSignal) -> Result<(), WatchError> {
        self.lifecycle.observe_abort(signal)
    }

    /// End the watch `aborted`: its acquisition context was aborted.
    pub fn abort(&self) {
        self.lifecycle.abort();
    }

    /// End the watch with `end` at once, dropping what is pending.
    pub fn end(&self, end: WatchEnd) {
        self.lifecycle.end(end);
    }

    /// The source sends nothing more after its last frames: deliver what is pending, then end `ended`.
    pub fn end_after_delivery(&self) {
        self.lifecycle.end_after_delivery();
    }

    /// Queue `value`, the source's new value; it replaces a pending failure.
    pub fn advance(&self, value: T, context: &Context) {
        self.lifecycle.feed(|frames| {
            frames.advance(value, context.clone());
        });
    }

    /// Queue a failure the source may recover from: the pending values are dropped (`value` keeps the last delivered
    /// value), and the listener gets `{ kind: "failed", error }`.
    pub fn fail(&self, error: AbortReason, context: &Context) {
        self.lifecycle.feed(|frames| {
            frames.fail(error, context.clone());
        });
    }
}

impl<T> NativeWatchHandle<T> for NativeWatch<T>
where
    T: Clone + Send + 'static,
{
    fn value(&self) -> T {
        self.lifecycle.value()
    }

    fn start(&self, listener: Listener<NativeWatchCall<T>>) -> Result<(), WatchError> {
        self.lifecycle.start(listener)
    }

    fn stop(&self) -> Closed {
        self.lifecycle.stop()
    }

    fn closed(&self) -> Closed {
        self.lifecycle.closed()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use pi_durable_rs_js::abort::AbortController;

    use super::*;

    /// A watch's `closed`, a weak reference to it, and whether it detached.
    type Forgotten = (
        Closed,
        std::sync::Weak<WatchLifecycle<Json, JsonFrames<Json>>>,
        Arc<AtomicBool>,
    );

    /// A watch of the number 1 with `observe_abort` on `signal`, stopped first when `stop`, with every handle to it
    /// dropped.
    fn forgotten(signal: &AbortSignal, stop: bool) -> Forgotten {
        let detached = Arc::new(AtomicBool::new(false));
        let watch = {
            let detached = detached.clone();
            Watch::new(
                Json::from(1.0),
                move || detached.store(true, Ordering::SeqCst),
                |_| {},
            )
        };
        watch.observe_abort(signal).unwrap();
        if stop {
            drop(watch.stop());
        }
        let closed = watch.closed();
        let weak = Arc::downgrade(&watch.lifecycle);
        (closed, weak, detached)
    }

    /// A started watch of the number 1 that sends every value its listener gets.
    fn sending() -> (Watch<Json>, tokio::sync::mpsc::UnboundedReceiver<Json>) {
        let watch = Watch::new(Json::from(1.0), || {}, |_| {});
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        watch
            .start(move |call, _context| {
                if let WatchCall::Value { value, .. } = call {
                    let _ = sender.send(value);
                }
                async { Ok(()) }
            })
            .unwrap();
        (watch, receiver)
    }

    fn advance(watch: &Watch<Json>, n: f64) {
        let value = Json::from(n);
        let ops: Arc<[Op]> = Arc::from([Op::Replace(value.clone())]);
        watch.advance(
            WatchCall::Value {
                value,
                ops,
                retired: false,
            },
            &crate::context::BACKGROUND_CONTEXT,
        );
    }

    fn current_thread_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn a_watch_without_a_spawner_started_and_fed_without_a_runtime_delivers_once_fed_on_one() {
        let (watch, mut values) = std::thread::spawn(|| {
            let (watch, values) = sending();
            advance(&watch, 2.0);
            (watch, values)
        })
        .join()
        .expect("start and advance do not panic without a runtime");
        current_thread_runtime().block_on(async {
            advance(&watch, 3.0);
            assert_eq!(values.recv().await, Some(Json::from(3.0)));
        });
    }

    /// Runs `future` with a guard of 10 seconds, so a watch that never delivers fails the test instead of hanging it.
    async fn within_guard<R>(future: impl Future<Output = R>) -> R {
        tokio::time::timeout(std::time::Duration::from_secs(10), future)
            .await
            .expect("the watch delivered and ended")
    }

    /// TypeScript chord's watch makes one listener call at a time. A delivery (B) claimed after the running one (A)
    /// gave back `scheduled` and before it set `running`, and then dropped unrun by its runtime while A is inside a
    /// listener call, gives back only its `scheduled`: A keeps `running`, so the next feed starts no delivery next to
    /// A.
    #[test]
    fn a_delivery_dropped_unrun_while_another_calls_its_listener_leaves_one_call_at_a_time() {
        let runner = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        // Takes B and never runs it.
        let idle = current_thread_runtime();
        let watch = Watch::new(Json::from(1.0), || {}, |_| {});
        advance(&watch, 2.0);
        let idle_handle = idle.handle().clone();
        let fed = watch.clone();
        *watch.lifecycle.before_drain.lock() = Some(Box::new(move || {
            std::thread::spawn(move || {
                let _idle = idle_handle.enter();
                advance(&fed, 3.0);
            })
            .join()
            .unwrap();
        }));
        let calling = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let (entered, calls) = std::sync::mpsc::channel();
        {
            let (calling, most, gate) = (calling.clone(), most.clone(), gate.clone());
            let _runner = runner.enter();
            watch
                .start(move |call, _context| {
                    let now = calling.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    if let WatchCall::Value { value, .. } = call {
                        let _ = entered.send(value);
                    }
                    let (calling, gate) = (calling.clone(), gate.clone());
                    async move {
                        gate.acquire().await.unwrap().forget();
                        calling.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .unwrap();
        }
        // A is inside its call, with the frame B was claimed for.
        assert_eq!(calls.recv().unwrap(), Json::from(3.0));
        drop(idle);
        assert!(
            watch.lifecycle.state.lock().running,
            "the dropped delivery left the running one its flag"
        );
        {
            let _runner = runner.enter();
            advance(&watch, 4.0);
        }
        gate.add_permits(1);
        assert_eq!(calls.recv().unwrap(), Json::from(4.0));
        gate.add_permits(1);
        assert_eq!(most.load(Ordering::SeqCst), 1);
    }

    /// TypeScript chord's `endAfterDelivery` always delivers what is pending, then ends `ended`. A feed from a thread
    /// with no runtime scheduled no delivery, so ending the watch schedules it.
    #[test]
    fn ending_after_delivery_delivers_what_a_feed_without_a_runtime_left_pending() {
        let (watch, mut values) = std::thread::spawn(|| {
            let (watch, values) = sending();
            advance(&watch, 2.0);
            (watch, values)
        })
        .join()
        .unwrap();
        current_thread_runtime().block_on(within_guard(async {
            watch.end_after_delivery();
            assert_eq!(values.recv().await, Some(Json::from(2.0)));
            assert_eq!(watch.closed().await, WatchEnd::Ended);
        }));
    }

    /// As above, for a delivery its runtime dropped unrun, which gave back its claim.
    #[test]
    fn ending_after_delivery_delivers_what_a_dropped_delivery_left_pending() {
        let runtime = current_thread_runtime();
        let (watch, mut values) = runtime.block_on(async {
            let (watch, values) = sending();
            advance(&watch, 2.0);
            (watch, values)
        });
        drop(runtime);
        current_thread_runtime().block_on(within_guard(async {
            watch.end_after_delivery();
            assert_eq!(values.recv().await, Some(Json::from(2.0)));
            assert_eq!(watch.closed().await, WatchEnd::Ended);
        }));
    }

    /// The reverse order: the watch ends while its delivery is scheduled on a runtime, and then that runtime drops the
    /// delivery unrun. No feed comes after the end, so the claim's drop delivers the rest on a thread of its own.
    #[test]
    fn ending_after_delivery_then_dropping_the_scheduled_delivery_delivers_what_is_pending() {
        let runtime = current_thread_runtime();
        let (watch, mut values) = runtime.block_on(async {
            let (watch, values) = sending();
            advance(&watch, 2.0);
            (watch, values)
        });
        assert!(watch.lifecycle.state.lock().scheduled);
        watch.end_after_delivery();
        drop(runtime);
        current_thread_runtime().block_on(within_guard(async {
            assert_eq!(values.recv().await, Some(Json::from(2.0)));
            assert_eq!(watch.closed().await, WatchEnd::Ended);
        }));
    }

    /// As above, for a delivery its runtime dropped in the middle of a listener call, with a frame fed during the
    /// call: the frame is delivered and the watch ends.
    #[test]
    fn ending_after_delivery_then_dropping_the_running_delivery_delivers_what_is_pending() {
        let watch = Watch::new(Json::from(1.0), || {}, |_| {});
        let (sender, mut values) = tokio::sync::mpsc::unbounded_channel();
        let runtime = current_thread_runtime();
        runtime.block_on(async {
            watch
                .start(move |call, _context| {
                    let mut stalls = false;
                    if let WatchCall::Value { value, .. } = call {
                        stalls = value == Json::from(2.0);
                        let _ = sender.send(value);
                    }
                    async move {
                        if stalls {
                            std::future::pending::<()>().await;
                        }
                        Ok(())
                    }
                })
                .unwrap();
            advance(&watch, 2.0);
            assert_eq!(values.recv().await, Some(Json::from(2.0)));
        });
        assert!(watch.lifecycle.state.lock().running);
        advance(&watch, 3.0);
        watch.end_after_delivery();
        drop(runtime);
        current_thread_runtime().block_on(within_guard(async {
            assert_eq!(values.recv().await, Some(Json::from(3.0)));
            assert_eq!(watch.closed().await, WatchEnd::Ended);
        }));
    }

    /// Ending a watch whose frames a feed without a runtime left pending, also from a thread with no runtime,
    /// delivers them on a thread of its own: no feed comes after the end.
    #[test]
    fn ending_after_delivery_without_a_runtime_delivers_what_is_pending() {
        let (watch, mut values) = std::thread::spawn(|| {
            let (watch, values) = sending();
            advance(&watch, 2.0);
            watch.end_after_delivery();
            (watch, values)
        })
        .join()
        .unwrap();
        current_thread_runtime().block_on(within_guard(async {
            assert_eq!(values.recv().await, Some(Json::from(2.0)));
            assert_eq!(watch.closed().await, WatchEnd::Ended);
        }));
    }

    /// A watch whose source ended before it was started, started from a thread with no runtime, delivers the rest.
    #[test]
    fn starting_without_a_runtime_after_the_source_ended_delivers_what_is_pending() {
        let watch = Watch::new(Json::from(1.0), || {}, |_| {});
        let (sender, mut values) = tokio::sync::mpsc::unbounded_channel();
        let started = watch.clone();
        std::thread::spawn(move || {
            advance(&started, 2.0);
            started.end_after_delivery();
            started
                .start(move |call, _context| {
                    if let WatchCall::Value { value, .. } = call {
                        let _ = sender.send(value);
                    }
                    async { Ok(()) }
                })
                .unwrap();
        })
        .join()
        .unwrap();
        current_thread_runtime().block_on(within_guard(async {
            assert_eq!(values.recv().await, Some(Json::from(2.0)));
            assert_eq!(watch.closed().await, WatchEnd::Ended);
        }));
    }

    /// A watch whose spawner drops the delivery of the rest (its event loop stopped) keeps it pending and never ends,
    /// as a promise of a stopped event loop, and the drop schedules nothing again.
    #[test]
    fn ending_after_delivery_with_a_spawner_that_drops_it_stays_pending() {
        let watch = Watch::with_spawn(Json::from(1.0), || {}, |_| {}, Arc::new(drop));
        let delivered = Arc::new(AtomicBool::new(false));
        let seen = delivered.clone();
        watch
            .start(move |_call, _context| {
                seen.store(true, Ordering::SeqCst);
                async { Ok(()) }
            })
            .unwrap();
        advance(&watch, 2.0);
        watch.end_after_delivery();
        let state = watch.lifecycle.state.lock();
        assert!(!state.scheduled && !state.running && state.end.is_none());
        drop(state);
        let closed = current_thread_runtime().block_on(async {
            tokio::time::timeout(std::time::Duration::from_millis(50), watch.closed()).await
        });
        assert!(closed.is_err());
        assert!(!delivered.load(Ordering::SeqCst));
    }

    #[test]
    fn a_delivery_its_runtime_dropped_unrun_leaves_the_next_feed_to_deliver() {
        let runtime = current_thread_runtime();
        // The delivery is spawned on this runtime, which never polls it, and dropped with it.
        let (watch, mut values) = runtime.block_on(async {
            let (watch, values) = sending();
            advance(&watch, 2.0);
            (watch, values)
        });
        drop(runtime);
        current_thread_runtime().block_on(async {
            advance(&watch, 3.0);
            assert_eq!(values.recv().await, Some(Json::from(3.0)));
        });
    }

    #[test]
    fn a_watch_with_a_spawner_delivers_where_it_spawns_whatever_thread_starts_it() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let spawn: Spawn = Arc::new(move |task| drop(handle.spawn(task)));
        let (sender, mut values) = tokio::sync::mpsc::unbounded_channel();
        std::thread::spawn(move || {
            let watch = Watch::with_spawn(Json::from(1.0), || {}, |_| {}, spawn);
            watch
                .start(move |call, _context| {
                    if let WatchCall::Value { value, .. } = call {
                        let _ = sender.send(value);
                    }
                    async { Ok(()) }
                })
                .unwrap();
            advance(&watch, 2.0);
        })
        .join()
        .unwrap();
        assert_eq!(values.blocking_recv(), Some(Json::from(2.0)));
    }

    #[tokio::test]
    async fn an_abort_listener_keeps_its_watch_until_the_abort_ends_it() {
        let controller = AbortController::new();
        let (closed, weak, detached) = forgotten(controller.signal(), false);
        // TypeScript chord's listener closes over the watch, so the signal keeps it.
        assert!(weak.upgrade().is_some());
        controller.abort(None);
        assert_eq!(closed.await, WatchEnd::Aborted);
        assert!(detached.load(Ordering::SeqCst));
        assert!(weak.upgrade().is_none());
        assert_eq!(controller.signal().listener_count(), 0);
    }

    #[tokio::test]
    async fn a_watch_ended_before_its_abort_is_released_by_the_signal() {
        let controller = AbortController::new();
        let (closed, weak, detached) = forgotten(controller.signal(), true);
        assert_eq!(closed.await, WatchEnd::Stopped);
        assert!(detached.load(Ordering::SeqCst));
        assert!(weak.upgrade().is_none());
        assert_eq!(controller.signal().listener_count(), 0);
    }
}
