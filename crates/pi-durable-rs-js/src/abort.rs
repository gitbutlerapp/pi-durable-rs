//! `AbortController` and `AbortSignal` as the DOM standard defines them and Node implements them.
//!
//! Chord's context (`pi_durable_rs_chord::context`), pi-ai and pi-durable pass one signal between them, so the type lives here, in
//! the crate they all depend on.
//!
//! JavaScript semantics kept:
//! - `abort(reason)` aborts once: later calls do nothing. Without a reason the signal's reason is a `DOMException`
//!   named `AbortError` with the message "This operation was aborted".
//! - Listeners run synchronously inside `abort`, in the order they were added, each once. A listener added to a signal
//!   that is aborted already never runs.
//! - [`AbortSignal::any`] follows the standard's dependent signals: a signal made from dependent signals depends on
//!   their sources instead, every source keeps only a weak reference to its dependents, and aborting a source first
//!   sets the reason of every live dependent, then runs the source's listeners, then each dependent's.
//!
//! Differences:
//! - A reason is an [`AbortReason`]: either an error (JavaScript's `instanceof Error`) or any other value. Identity
//!   (`===`) is [`AbortReason::ptr_eq`] and [`AbortSignal`]'s `PartialEq`.
//! - A dependent signal that nothing holds is dropped with its listeners. Node keeps a dependent signal that has
//!   listeners alive for as long as its sources live.
//! - [`AbortSignal::attach`] keeps data per signal for as long as the signal lives, which JavaScript code does with a
//!   `WeakMap` keyed by the signal.
//! - [`AbortSignal::wait`] is a future that ends when the signal aborts, for `select!` where JavaScript adds a
//!   listener that settles a promise.

use std::any::{Any, TypeId};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll, Waker};

/// An error value: what JavaScript's `instanceof Error` accepts.
trait ErrorValue: Error + Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;
}

impl<T: Error + Send + Sync + 'static> ErrorValue for T {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone)]
enum ReasonValue {
    Error(Arc<dyn ErrorValue>),
    Other(Arc<dyn Any + Send + Sync>),
}

/// The reason of an aborted signal: `signal.reason`, any JavaScript value.
#[derive(Clone)]
pub struct AbortReason(ReasonValue);

impl AbortReason {
    /// A reason that is an error, as `abort(new Error(...))` gives.
    pub fn error<E: Error + Send + Sync + 'static>(error: E) -> Self {
        Self::from_error_arc(Arc::new(error))
    }

    /// An error reason that is this very object, so [`AbortReason::ptr_eq`] can find it again.
    pub fn from_error_arc<E: Error + Send + Sync + 'static>(error: Arc<E>) -> Self {
        Self(ReasonValue::Error(error))
    }

    /// A reason that is no error, as `abort("child")` gives.
    pub fn value<T: Any + Send + Sync>(value: T) -> Self {
        Self::from_value_arc(Arc::new(value))
    }

    /// A reason that is this very object and no error.
    pub fn from_value_arc<T: Any + Send + Sync>(value: Arc<T>) -> Self {
        Self(ReasonValue::Other(value))
    }

    /// `reason instanceof Error`.
    pub fn is_error(&self) -> bool {
        matches!(self.0, ReasonValue::Error(_))
    }

    /// The reason as an error, when it is one.
    pub fn as_error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
        match &self.0 {
            ReasonValue::Error(error) => Some(&**error as &(dyn Error + Send + Sync + 'static)),
            ReasonValue::Other(_) => None,
        }
    }

    /// The reason as a `T`, when it is one.
    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        match &self.0 {
            ReasonValue::Error(error) => (**error).as_any().downcast_ref(),
            ReasonValue::Other(value) => value.downcast_ref(),
        }
    }

    /// Whether both are the same object, JavaScript's `===` on objects.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        self.data_ptr() == other.data_ptr()
    }

    fn data_ptr(&self) -> *const () {
        match &self.0 {
            ReasonValue::Error(error) => Arc::as_ptr(error).cast(),
            ReasonValue::Other(value) => Arc::as_ptr(value).cast(),
        }
    }
}

impl fmt::Debug for AbortReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            ReasonValue::Error(error) => write!(f, "AbortReason({error:?})"),
            ReasonValue::Other(value) => {
                if let Some(text) = value.downcast_ref::<&str>() {
                    write!(f, "AbortReason({text:?})")
                } else if let Some(text) = value.downcast_ref::<String>() {
                    write!(f, "AbortReason({text:?})")
                } else {
                    f.write_str("AbortReason(..)")
                }
            }
        }
    }
}

/// An error's message, or JavaScript's `String(value)` of any other value: strings as they are, numbers as JavaScript
/// writes them, booleans, JSON values as `String()` converts them, and `[object Object]` for every other value.
impl fmt::Display for AbortReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            ReasonValue::Error(error) => fmt::Display::fmt(error, f),
            ReasonValue::Other(value) => f.write_str(&value_string(&**value)),
        }
    }
}

/// JavaScript's `String(value)` of a reason that is no error.
fn value_string(value: &(dyn Any + Send + Sync)) -> String {
    macro_rules! numbers {
        ($($number:ty),*) => {
            $(if let Some(number) = value.downcast_ref::<$number>() {
                return crate::number_to_string(*number as f64);
            })*
        };
    }
    if let Some(text) = value.downcast_ref::<&str>() {
        return (*text).to_owned();
    }
    if let Some(text) = value.downcast_ref::<String>() {
        return text.clone();
    }
    if let Some(flag) = value.downcast_ref::<bool>() {
        return flag.to_string();
    }
    if let Some(json) = value.downcast_ref::<serde_json::Value>() {
        return json_string(json);
    }
    numbers!(
        f64, f32, i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize
    );
    "[object Object]".to_owned()
}

/// `${object.key}` of a property of an object read from JSON: [`json_string`] of its value, `undefined` when the
/// object has no such key.
pub fn property_string(value: Option<&serde_json::Value>) -> String {
    value.map_or_else(|| "undefined".to_owned(), json_string)
}

/// JavaScript's `String(value)` of a JSON value: an array joins its items with `,`, `null` items as empty strings.
pub fn json_string(value: &serde_json::Value) -> String {
    use serde_json::Value;
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => crate::number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                item => json_string(item),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
    }
}

/// `new DOMException(message, name)`: an error with a name, such as `AbortError`. Its text is the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomException {
    /// The text the exception was made with.
    pub message: String,
    /// The kind of exception, such as `AbortError` or `TimeoutError`.
    pub name: String,
}

impl DomException {
    /// `new DOMException(message, name)`.
    pub fn new(message: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            name: name.into(),
        }
    }
}

impl fmt::Display for DomException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for DomException {}

/// Identifies a listener added with [`AbortSignal::add_abort_listener`], to remove it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AbortListenerId(u64);

type Listener = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct SignalState {
    reason: Option<AbortReason>,
    listeners: Vec<(AbortListenerId, Listener)>,
    next_listener: u64,
    /// Signals made by `AbortSignal.any` from this one: aborted with it.
    dependents: Vec<Weak<SignalInner>>,
    /// For a signal made by `AbortSignal.any`, the signals it was made from.
    sources: Option<Vec<Weak<SignalInner>>>,
    attachments: Vec<(TypeId, Box<dyn Any + Send + Sync>)>,
}

#[derive(Default)]
struct SignalInner {
    state: Mutex<SignalState>,
}

impl SignalInner {
    fn lock(&self) -> MutexGuard<'_, SignalState> {
        // A listener that panicked poisons nothing this module relies on: every update is complete before it runs.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// `AbortSignal`: a handle to one signal. Clones are the same signal; `==` is JavaScript's `===`.
#[derive(Clone)]
pub struct AbortSignal {
    inner: Arc<SignalInner>,
}

impl AbortSignal {
    fn new() -> Self {
        Self {
            inner: Arc::new(SignalInner::default()),
        }
    }

    /// `signal.aborted`.
    pub fn aborted(&self) -> bool {
        self.inner.lock().reason.is_some()
    }

    /// `signal.reason`: `None` while the signal is not aborted.
    pub fn reason(&self) -> Option<AbortReason> {
        self.inner.lock().reason.clone()
    }

    /// `signal.throwIfAborted()`.
    pub fn throw_if_aborted(&self) -> Result<(), AbortReason> {
        self.reason().map_or(Ok(()), Err)
    }

    /// `signal.addEventListener("abort", listener, { once: true })`. A listener added to an aborted signal never runs.
    /// Code that checks [`AbortSignal::aborted`] first uses [`AbortSignal::add_abort_listener_or_run`] instead, since
    /// another thread may abort the signal between the check and this call.
    pub fn add_abort_listener(&self, listener: impl FnOnce() + Send + 'static) -> AbortListenerId {
        let mut state = self.inner.lock();
        let id = AbortListenerId(state.next_listener);
        state.next_listener += 1;
        if state.reason.is_none() {
            state.listeners.push((id, Box::new(listener)));
        }
        id
    }

    /// `listener` as an abort listener, or run at once when the signal is aborted already. The check and the
    /// registration happen under the signal's lock, so an abort from another thread cannot fall between them, as it can
    /// between [`AbortSignal::aborted`] and [`AbortSignal::add_abort_listener`]. JavaScript code that checks
    /// `signal.aborted` and then adds a listener has no such window, since nothing aborts in between. Returns the
    /// listener's id, or `None` when it ran.
    pub fn add_abort_listener_or_run(
        &self,
        listener: impl FnOnce() + Send + 'static,
    ) -> Option<AbortListenerId> {
        {
            let mut state = self.inner.lock();
            if state.reason.is_none() {
                let id = AbortListenerId(state.next_listener);
                state.next_listener += 1;
                state.listeners.push((id, Box::new(listener)));
                return Some(id);
            }
        }
        listener();
        None
    }

    /// [`AbortSignal::add_abort_listener`] with a guard that removes the listener when dropped, as `addEventListener`
    /// paired with `finally { signal.removeEventListener(...) }`.
    pub fn add_abort_listener_guard(
        &self,
        listener: impl FnOnce() + Send + 'static,
    ) -> RemoveListenerOnDrop {
        RemoveListenerOnDrop {
            signal: self.clone(),
            id: self.add_abort_listener(listener),
        }
    }

    /// [`AbortSignal::add_abort_listener_or_run`] with a guard that removes the listener when dropped, `None` when the
    /// listener ran at once because the signal is aborted already.
    pub fn add_abort_listener_or_run_guard(
        &self,
        listener: impl FnOnce() + Send + 'static,
    ) -> Option<RemoveListenerOnDrop> {
        self.add_abort_listener_or_run(listener)
            .map(|id| RemoveListenerOnDrop {
                signal: self.clone(),
                id,
            })
    }

    /// `signal.removeEventListener("abort", listener)`.
    pub fn remove_abort_listener(&self, id: AbortListenerId) {
        self.inner
            .lock()
            .listeners
            .retain(|(listener, _)| *listener != id);
    }

    /// `getEventListeners(signal, "abort").length` (`node:events`): the listeners added and not yet removed or run.
    pub fn listener_count(&self) -> usize {
        self.inner.lock().listeners.len()
    }

    /// `AbortSignal.any(signals)`: a signal aborted with the reason of the first of `signals` to abort, aborted
    /// already when one of them is.
    pub fn any(signals: &[AbortSignal]) -> AbortSignal {
        let result = AbortSignal::new();
        for signal in signals {
            if let Some(reason) = signal.reason() {
                result.inner.lock().reason = Some(reason);
                return result;
            }
        }
        let mut sources: Vec<Arc<SignalInner>> = Vec::new();
        for signal in signals {
            let own_sources = signal.inner.lock().sources.clone();
            let candidates = match own_sources {
                None => vec![signal.inner.clone()],
                Some(own) => own.iter().filter_map(Weak::upgrade).collect(),
            };
            for source in candidates {
                if !sources.iter().any(|known| Arc::ptr_eq(known, &source)) {
                    sources.push(source);
                }
            }
        }
        let weak_result = Arc::downgrade(&result.inner);
        // A source another thread aborted since the check above has handed out its dependents already: the result
        // takes its reason here, under the source's lock, or it would never abort.
        let mut aborted = None;
        for source in &sources {
            let mut state = source.lock();
            if let Some(reason) = &state.reason {
                aborted.get_or_insert_with(|| reason.clone());
                continue;
            }
            // Drop entries of dependents that are gone, so a long-lived source keeps only live ones.
            state
                .dependents
                .retain(|dependent| dependent.strong_count() > 0);
            state.dependents.push(weak_result.clone());
        }
        {
            let mut state = result.inner.lock();
            state.sources = Some(sources.iter().map(Arc::downgrade).collect());
            if state.reason.is_none() {
                state.reason = aborted;
            }
        }
        result
    }

    /// A future that ends once the signal aborts, at once if it is aborted already.
    pub fn wait(&self) -> WaitAborted {
        WaitAborted {
            signal: self.clone(),
            listener: None,
        }
    }

    /// Whether both handles are the same signal.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// A reference that does not keep the signal alive, as JavaScript's `WeakRef`.
    pub fn downgrade(&self) -> WeakAbortSignal {
        WeakAbortSignal(Arc::downgrade(&self.inner))
    }

    /// Keeps `value` with this signal for as long as the signal lives, replacing an earlier value of the same type.
    /// JavaScript code keeps such data in a `WeakMap` keyed by the signal; a private type keeps it private.
    pub fn attach<T: Any + Send + Sync>(&self, value: T) {
        let mut state = self.inner.lock();
        let type_id = TypeId::of::<T>();
        state.attachments.retain(|(id, _)| *id != type_id);
        state.attachments.push((type_id, Box::new(value)));
    }

    /// The value of type `T` attached to this signal.
    pub fn attached<T: Any + Clone>(&self) -> Option<T> {
        let state = self.inner.lock();
        state
            .attachments
            .iter()
            .find(|(id, _)| *id == TypeId::of::<T>())
            .and_then(|(_, value)| value.downcast_ref::<T>().cloned())
    }

    /// The standard's "signal abort": sets the reason of this signal and its live dependents, then runs this signal's
    /// listeners, then each dependent's.
    fn signal_abort(&self, reason: AbortReason) {
        let (listeners, dependents) = {
            let mut state = self.inner.lock();
            if state.reason.is_some() {
                return;
            }
            state.reason = Some(reason.clone());
            (
                std::mem::take(&mut state.listeners),
                std::mem::take(&mut state.dependents),
            )
        };
        let mut dependent_listeners = Vec::new();
        for dependent in dependents.iter().filter_map(Weak::upgrade) {
            let mut state = dependent.lock();
            if state.reason.is_none() {
                state.reason = Some(reason.clone());
                dependent_listeners.push(std::mem::take(&mut state.listeners));
            }
        }
        for (_, listener) in listeners {
            listener();
        }
        for listeners in dependent_listeners {
            for (_, listener) in listeners {
                listener();
            }
        }
    }
}

impl PartialEq for AbortSignal {
    fn eq(&self, other: &Self) -> bool {
        self.ptr_eq(other)
    }
}

impl Eq for AbortSignal {}

impl fmt::Debug for AbortSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbortSignal")
            .field("ptr", &Arc::as_ptr(&self.inner))
            .field("reason", &self.reason())
            .finish()
    }
}

/// A weak reference to an [`AbortSignal`].
#[derive(Clone)]
pub struct WeakAbortSignal(Weak<SignalInner>);

impl WeakAbortSignal {
    /// `weakRef.deref()`.
    pub fn upgrade(&self) -> Option<AbortSignal> {
        self.0.upgrade().map(|inner| AbortSignal { inner })
    }
}

impl fmt::Debug for WeakAbortSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WeakAbortSignal")
    }
}

/// `AbortController`: owns a signal and aborts it.
#[derive(Clone, Debug)]
pub struct AbortController {
    signal: AbortSignal,
}

impl AbortController {
    /// `new AbortController()`.
    pub fn new() -> Self {
        Self {
            signal: AbortSignal::new(),
        }
    }

    /// `controller.signal`.
    pub fn signal(&self) -> &AbortSignal {
        &self.signal
    }

    /// `controller.abort(reason)`. `None` is `abort()`: the reason becomes a `DOMException` named `AbortError`.
    pub fn abort(&self, reason: Option<AbortReason>) {
        let reason = reason.unwrap_or_else(|| {
            AbortReason::error(DomException::new(
                "This operation was aborted",
                "AbortError",
            ))
        });
        self.signal.signal_abort(reason);
    }
}

impl Default for AbortController {
    fn default() -> Self {
        Self::new()
    }
}

/// A controller that aborts when dropped, as `try { ... } finally { controller.abort() }`. Hold it in the future that
/// does the work, so the abort also runs when a caller drops that future before it completes, for example in a
/// `select!` or after a timeout, where a `finally` written as code at the end of the future never runs.
#[derive(Debug, Default)]
pub struct AbortOnDrop(AbortController);

impl AbortOnDrop {
    /// A guard for a new controller.
    pub fn new() -> Self {
        Self(AbortController::new())
    }

    /// The guarded controller, for `abort` with a reason or a clone that does not abort on drop.
    pub fn controller(&self) -> &AbortController {
        &self.0
    }

    /// `controller.signal`.
    pub fn signal(&self) -> &AbortSignal {
        self.0.signal()
    }
}

impl Drop for AbortOnDrop {
    /// `controller.abort()`; does nothing when the signal already aborted.
    fn drop(&mut self) {
        self.0.abort(None);
    }
}

/// An abort listener that is removed from its signal when dropped, as `try { ... } finally {
/// signal.removeEventListener("abort", listener) }`. Hold it in the future that does the work, so the listener is also
/// removed when a caller drops that future before it completes, for example in a `select!` or after a timeout.
/// Otherwise a long-lived signal keeps one listener and its closure per dropped future. Made by
/// [`AbortSignal::add_abort_listener_guard`].
#[derive(Debug)]
pub struct RemoveListenerOnDrop {
    signal: AbortSignal,
    id: AbortListenerId,
}

impl RemoveListenerOnDrop {
    /// The signal the listener was added to.
    pub fn signal(&self) -> &AbortSignal {
        &self.signal
    }

    /// The listener's id, to remove it before the guard drops. Removing it twice does nothing.
    pub fn id(&self) -> AbortListenerId {
        self.id
    }
}

impl Drop for RemoveListenerOnDrop {
    /// `signal.removeEventListener("abort", listener)`; does nothing when the listener ran or was removed already.
    fn drop(&mut self) {
        self.signal.remove_abort_listener(self.id);
    }
}

/// The future of [`AbortSignal::wait`].
pub struct WaitAborted {
    signal: AbortSignal,
    listener: Option<(AbortListenerId, Arc<Mutex<Option<Waker>>>)>,
}

impl Future for WaitAborted {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.signal.aborted() {
            return Poll::Ready(());
        }
        match &self.listener {
            Some((_, waker)) => {
                *waker
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(cx.waker().clone());
            }
            None => {
                let waker = Arc::new(Mutex::new(Some(cx.waker().clone())));
                let woken = waker.clone();
                let Some(id) = self.signal.add_abort_listener_or_run(move || {
                    let waker = woken
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take();
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }) else {
                    // The signal aborted after the check above.
                    return Poll::Ready(());
                };
                self.listener = Some((id, waker));
            }
        }
        Poll::Pending
    }
}

impl Drop for WaitAborted {
    fn drop(&mut self) {
        if let Some((id, _)) = self.listener.take() {
            self.signal.remove_abort_listener(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn abort_on_drop_aborts_its_signal_when_dropped() {
        let guard = AbortOnDrop::new();
        let signal = guard.signal().clone();
        assert!(!signal.aborted());
        drop(guard);
        assert!(signal.aborted());
        let reason = signal.reason().expect("an aborted signal has a reason");
        assert_eq!(reason.to_string(), "This operation was aborted");
    }

    #[tokio::test]
    async fn abort_on_drop_aborts_when_the_future_holding_it_is_dropped() {
        let guard = AbortOnDrop::new();
        let signal = guard.signal().clone();
        let work = async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        };
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(10), work).await;
        assert!(timed_out.is_err());
        assert!(signal.aborted());
    }

    #[test]
    fn abort_on_drop_keeps_an_earlier_reason() {
        let guard = AbortOnDrop::new();
        let signal = guard.signal().clone();
        guard.controller().abort(Some(AbortReason::value("first")));
        drop(guard);
        assert_eq!(
            signal.reason().map(|reason| reason.to_string()).as_deref(),
            Some("first")
        );
    }

    #[test]
    fn remove_listener_on_drop_removes_its_listener_when_dropped() {
        let controller = AbortController::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let guard = controller.signal().add_abort_listener_guard(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(controller.signal().listener_count(), 1);
        drop(guard);
        assert_eq!(controller.signal().listener_count(), 0);
        controller.abort(None);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn remove_listener_on_drop_removes_when_the_future_holding_it_is_dropped() {
        let controller = AbortController::new();
        let guard = controller.signal().add_abort_listener_guard(|| {});
        let work = async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        };
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(10), work).await;
        assert!(timed_out.is_err());
        assert_eq!(controller.signal().listener_count(), 0);
    }

    #[test]
    fn remove_listener_on_drop_or_run_runs_at_once_on_an_aborted_signal() {
        let controller = AbortController::new();
        let guard = controller.signal().add_abort_listener_or_run_guard(|| {});
        assert_eq!(controller.signal().listener_count(), 1);
        drop(guard);
        assert_eq!(controller.signal().listener_count(), 0);
        controller.abort(None);
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let guard = controller
            .signal()
            .add_abort_listener_or_run_guard(move || {
                counted.fetch_add(1, Ordering::SeqCst);
            });
        assert!(guard.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remove_listener_on_drop_after_the_listener_ran_does_nothing() {
        let controller = AbortController::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let guard = controller.signal().add_abort_listener_guard(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        controller.abort(None);
        drop(guard);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(controller.signal().listener_count(), 0);
    }

    #[test]
    fn reasons_display_as_javascript_string_does() {
        assert_eq!(AbortReason::value("child").to_string(), "child");
        assert_eq!(AbortReason::value(String::from("text")).to_string(), "text");
        assert_eq!(AbortReason::value(5_u8).to_string(), "5");
        assert_eq!(AbortReason::value(1.5_f64).to_string(), "1.5");
        assert_eq!(AbortReason::value(1e21_f64).to_string(), "1e+21");
        assert_eq!(AbortReason::value(true).to_string(), "true");
        let json = serde_json::json!([1, null, "a", [2, 3], {}]);
        assert_eq!(
            AbortReason::value(json).to_string(),
            "1,,a,2,3,[object Object]"
        );
        assert_eq!(
            AbortReason::value(serde_json::Value::Null).to_string(),
            "null"
        );
        assert_eq!(
            AbortReason::value(serde_json::json!({ "a": 1 })).to_string(),
            "[object Object]"
        );
        let error = AbortReason::error(DomException::new(
            "This operation was aborted",
            "AbortError",
        ));
        assert_eq!(error.to_string(), "This operation was aborted");
    }

    #[test]
    fn abort_runs_listeners_once_and_keeps_the_first_reason() {
        let controller = AbortController::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        controller.signal().add_abort_listener(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        controller.abort(Some(AbortReason::value("first")));
        controller.abort(Some(AbortReason::value("second")));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            controller.signal().reason().unwrap().downcast_ref::<&str>(),
            Some(&"first")
        );
    }

    #[test]
    fn abort_without_a_reason_gives_an_abort_error() {
        let controller = AbortController::new();
        controller.abort(None);
        let reason = controller.signal().reason().unwrap();
        assert!(reason.is_error());
        let exception = reason.downcast_ref::<DomException>().unwrap();
        assert_eq!(exception.name, "AbortError");
        assert_eq!(exception.message, "This operation was aborted");
    }

    #[test]
    fn removed_listeners_do_not_run() {
        let controller = AbortController::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let id = controller.signal().add_abort_listener(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        controller.signal().remove_abort_listener(id);
        controller.abort(None);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn any_follows_the_sources_of_dependent_signals() {
        let parent = AbortController::new();
        let first = AbortController::new();
        let second = AbortController::new();
        let outer = AbortSignal::any(&[parent.signal().clone(), first.signal().clone()]);
        let inner = AbortSignal::any(&[outer.clone(), second.signal().clone()]);
        let weak_outer = outer.downgrade();
        drop(outer);
        assert!(weak_outer.upgrade().is_none());
        parent.abort(Some(AbortReason::value("parent")));
        assert_eq!(
            inner.reason().unwrap().downcast_ref::<&str>(),
            Some(&"parent")
        );
    }

    #[test]
    fn any_of_an_aborted_signal_is_aborted() {
        let controller = AbortController::new();
        controller.abort(Some(AbortReason::value(1)));
        let combined = AbortSignal::any(&[
            AbortController::new().signal().clone(),
            controller.signal().clone(),
        ]);
        assert!(combined.aborted());
    }

    #[test]
    fn add_abort_listener_or_run_runs_a_listener_of_an_aborted_signal() {
        let controller = AbortController::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let id = controller.signal().add_abort_listener_or_run(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        assert!(id.is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        controller.abort(None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let counted = calls.clone();
        let id = controller.signal().add_abort_listener_or_run(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        assert!(id.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn add_abort_listener_or_run_runs_every_listener_once_under_aborts_from_another_thread() {
        // Each round adds a listener while another thread aborts the signal: it runs exactly once, whichever wins.
        for _ in 0..2000 {
            let controller = AbortController::new();
            let calls = Arc::new(AtomicUsize::new(0));
            let start = Arc::new(std::sync::Barrier::new(2));
            let aborter = {
                let controller = controller.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    controller.abort(None);
                })
            };
            start.wait();
            let counted = calls.clone();
            controller.signal().add_abort_listener_or_run(move || {
                counted.fetch_add(1, Ordering::SeqCst);
            });
            aborter.join().unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn any_is_aborted_when_a_source_aborts_from_another_thread() {
        for _ in 0..2000 {
            let first = AbortController::new();
            let second = AbortController::new();
            let start = Arc::new(std::sync::Barrier::new(2));
            let aborter = {
                let second = second.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    second.abort(None);
                })
            };
            start.wait();
            let combined = AbortSignal::any(&[first.signal().clone(), second.signal().clone()]);
            aborter.join().unwrap();
            assert!(combined.aborted());
        }
    }

    #[test]
    fn wait_ends_when_the_signal_aborts() {
        let controller = AbortController::new();
        let mut wait = Box::pin(controller.signal().wait());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        controller.abort(None);
        assert!(wait.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn listener_count_counts_listeners_not_yet_removed_or_run() {
        let controller = AbortController::new();
        let signal = controller.signal();
        let first = signal.add_abort_listener(|| {});
        signal.add_abort_listener(|| {});
        assert_eq!(signal.listener_count(), 2);
        signal.remove_abort_listener(first);
        assert_eq!(signal.listener_count(), 1);
        controller.abort(None);
        assert_eq!(signal.listener_count(), 0);
    }
}
