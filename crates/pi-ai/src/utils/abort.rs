//! Port of packages/ai/src/utils/abort.ts at upstream 0b251093e.
//!
//! Rust has no `AbortController`/`AbortSignal`, so this file also holds them, the part of the web platform API that
//! pi-ai uses: `aborted`, `reason`, `throwIfAborted`, `abort` listeners, `AbortSignal.abort()` and
//! `AbortSignal.any()`, plus `wait_aborted`, the Rust way to await an abort.
//!
//! Deviations:
//! - An abort reason is an `AbortReason` (an error name and message), not any JavaScript value. `abort()` without a
//!   reason gives the platform's `AbortError` "This operation was aborted".
//! - `raceWithAbortSignal` drops the operation when the signal wins. A dropped Rust future stops, so there is no
//!   abandoned promise left whose rejection must be observed.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use tokio::sync::Notify;

/// Why a signal aborted: `signal.reason`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct AbortReason {
    /// The error's `name`, such as `AbortError` or `TimeoutError`.
    pub name: String,
    pub message: String,
}

impl AbortReason {
    pub fn new(name: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            message: message.into(),
        }
    }

    /// The `DOMException` `abort()` uses when given no reason.
    pub fn abort_error() -> Self {
        Self::new("AbortError", "This operation was aborted")
    }
}

/// Identifies a listener added with `AbortSignal::add_listener`, to remove it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AbortListenerId(u64);

type Listener = Box<dyn FnOnce(&AbortReason) + Send>;

#[derive(Default)]
struct SignalState {
    reason: Option<AbortReason>,
    listeners: Vec<(AbortListenerId, Listener)>,
}

#[derive(Default)]
struct SignalInner {
    state: Mutex<SignalState>,
    notify: Notify,
}

static NEXT_LISTENER_ID: AtomicU64 = AtomicU64::new(0);

/// `AbortSignal`: a cheap handle; clones share one signal.
#[derive(Clone, Default)]
pub struct AbortSignal {
    inner: Arc<SignalInner>,
}

impl std::fmt::Debug for AbortSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortSignal")
            .field("reason", &self.reason())
            .finish()
    }
}

impl AbortSignal {
    /// `AbortSignal.abort(reason)`: a signal that is already aborted.
    pub fn abort(reason: Option<AbortReason>) -> Self {
        let controller = AbortController::new();
        controller.abort(reason);
        controller.signal()
    }

    /// `AbortSignal.any(signals)`: aborts with the reason of the first of `signals` to abort.
    pub fn any(signals: &[AbortSignal]) -> Self {
        let controller = AbortController::new();
        for signal in signals {
            if let Some(reason) = signal.reason() {
                controller.abort(Some(reason));
                return controller.signal();
            }
        }
        for signal in signals {
            let controller = controller.clone();
            signal.add_listener(move |reason| controller.abort(Some(reason.clone())));
        }
        controller.signal()
    }

    /// `signal.aborted`.
    pub fn aborted(&self) -> bool {
        self.inner.state.lock().reason.is_some()
    }

    /// `signal.reason`: `None` until the signal aborts.
    pub fn reason(&self) -> Option<AbortReason> {
        self.inner.state.lock().reason.clone()
    }

    /// `signal.throwIfAborted()`.
    pub fn throw_if_aborted(&self) -> Result<(), AbortReason> {
        match self.reason() {
            Some(reason) => Err(reason),
            None => Ok(()),
        }
    }

    /// `signal.addEventListener("abort", listener, { once: true })`. As on the platform, a listener added after the
    /// signal aborted never runs.
    pub fn add_listener(
        &self,
        listener: impl FnOnce(&AbortReason) + Send + 'static,
    ) -> AbortListenerId {
        let id = AbortListenerId(NEXT_LISTENER_ID.fetch_add(1, Ordering::Relaxed));
        let mut state = self.inner.state.lock();
        if state.reason.is_none() {
            state.listeners.push((id, Box::new(listener)));
        }
        id
    }

    /// `signal.removeEventListener("abort", listener)`.
    pub fn remove_listener(&self, id: AbortListenerId) {
        self.inner
            .state
            .lock()
            .listeners
            .retain(|(listener_id, _)| *listener_id != id);
    }

    /// Resolves with the reason once the signal aborts; at once when it already has.
    pub async fn wait_aborted(&self) -> AbortReason {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(reason) = self.reason() {
                return reason;
            }
            notified.await;
        }
    }

    /// Whether both handles are the same signal.
    pub fn ptr_eq(&self, other: &AbortSignal) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

/// `AbortController`. Clones share one controller.
#[derive(Clone, Default)]
pub struct AbortController {
    signal: AbortSignal,
}

impl AbortController {
    pub fn new() -> Self {
        Self::default()
    }

    /// `controller.signal`.
    pub fn signal(&self) -> AbortSignal {
        self.signal.clone()
    }

    /// `controller.abort(reason)`: the first call aborts the signal and runs its listeners in the order they were
    /// added; later calls do nothing.
    pub fn abort(&self, reason: Option<AbortReason>) {
        let (reason, listeners) = {
            let mut state = self.signal.inner.state.lock();
            if state.reason.is_some() {
                return;
            }
            let reason = reason.unwrap_or_else(AbortReason::abort_error);
            state.reason = Some(reason.clone());
            (reason, std::mem::take(&mut state.listeners))
        };
        self.signal.inner.notify.notify_waiters();
        for (_, listener) in listeners {
            listener(&reason);
        }
    }
}

fn abort_reason(signal: &AbortSignal) -> AbortReason {
    if let Some(reason) = signal.reason() {
        return reason;
    }
    AbortReason::new("AbortError", "The operation was aborted")
}

/// Create an operation-local signal for public APIs whose signal is optional.
pub fn operation_signal(signal: Option<&AbortSignal>) -> AbortSignal {
    match signal {
        Some(signal) => signal.clone(),
        None => AbortController::new().signal(),
    }
}

/// Stop waiting for an operation when its signal aborts. The operation is dropped then.
pub async fn race_with_abort_signal<T, E>(
    operation: impl Future<Output = Result<T, E>>,
    signal: &AbortSignal,
) -> Result<T, E>
where
    E: From<AbortReason>,
{
    if signal.aborted() {
        return Err(abort_reason(signal).into());
    }
    tokio::select! {
        biased;
        result = operation => result,
        reason = signal.wait_aborted() => Err(reason.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn race_returns_the_operation_result_until_the_signal_aborts() {
        let controller = AbortController::new();
        let signal = controller.signal();
        let ok: Result<u8, AbortReason> = race_with_abort_signal(async { Ok(1) }, &signal).await;
        assert_eq!(ok, Ok(1));

        let pending =
            race_with_abort_signal(std::future::pending::<Result<u8, AbortReason>>(), &signal);
        controller.abort(Some(AbortReason::new("Error", "stop")));
        assert_eq!(pending.await, Err(AbortReason::new("Error", "stop")));

        let already: Result<u8, AbortReason> =
            race_with_abort_signal(async { Ok(1) }, &signal).await;
        assert_eq!(already, Err(AbortReason::new("Error", "stop")));
    }

    #[test]
    fn listeners_run_once_in_order_and_can_be_removed() {
        let controller = AbortController::new();
        let signal = controller.signal();
        let calls = Arc::new(Mutex::new(Vec::new()));
        for name in ["first", "removed", "second"] {
            let calls = calls.clone();
            let id = signal
                .add_listener(move |reason| calls.lock().push(format!("{name}: {}", reason.name)));
            if name == "removed" {
                signal.remove_listener(id);
            }
        }
        controller.abort(None);
        controller.abort(Some(AbortReason::new("Error", "again")));
        assert_eq!(*calls.lock(), ["first: AbortError", "second: AbortError"]);
        assert_eq!(signal.reason(), Some(AbortReason::abort_error()));
    }

    #[test]
    fn any_follows_the_first_signal_to_abort() {
        let first = AbortController::new();
        let second = AbortController::new();
        let combined = AbortSignal::any(&[first.signal(), second.signal()]);
        assert!(!combined.aborted());
        second.abort(Some(AbortReason::new("Error", "second")));
        first.abort(None);
        assert_eq!(combined.reason(), Some(AbortReason::new("Error", "second")));
        assert!(operation_signal(Some(&combined)).ptr_eq(&combined));
        assert!(!operation_signal(None).aborted());
    }
}
