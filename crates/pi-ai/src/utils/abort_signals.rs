//! Port of packages/ai/src/utils/abort-signals.ts at upstream 0b251093e.
//!
//! Deviation from upstream: dropping a [`CombinedAbortSignal`] also removes its listeners from the sources, as
//! `cleanup()` does. Upstream's callers call `cleanup()` in a `finally`; a Rust future that holds the value and is
//! dropped before it completes (`select!`, a timeout) runs no `finally`, and would leave one listener per drop on a
//! long-lived source.

use std::sync::Mutex;

use pi_js::abort::{AbortController, AbortSignal, RemoveListenerOnDrop};

pub struct CombinedAbortSignal {
    pub signal: Option<AbortSignal>,
    cleanup: Mutex<Vec<RemoveListenerOnDrop>>,
}

impl CombinedAbortSignal {
    /// Removes the listeners the combined signal added to its sources. Dropping the value does the same.
    pub fn cleanup(&self) {
        let listeners = std::mem::take(
            &mut *self
                .cleanup
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        drop(listeners);
    }
}

pub fn combine_abort_signals(signals: &[Option<&AbortSignal>]) -> CombinedAbortSignal {
    let active_signals: Vec<&AbortSignal> = signals.iter().flatten().copied().collect();
    if active_signals.is_empty() {
        return CombinedAbortSignal {
            signal: None,
            cleanup: Mutex::default(),
        };
    }
    if active_signals.len() == 1 {
        return CombinedAbortSignal {
            signal: Some(active_signals[0].clone()),
            cleanup: Mutex::default(),
        };
    }

    let controller = AbortController::new();
    let mut listeners = Vec::new();
    let abort = |controller: &AbortController, signal: &AbortSignal| {
        if !controller.signal().aborted() {
            controller.abort(signal.reason());
        }
    };

    for signal in active_signals {
        if signal.aborted() {
            abort(&controller, signal);
            break;
        }
        let listener_controller = controller.clone();
        // A listener holds a weak reference: the source signal must not keep itself alive through its own listener.
        let source = signal.downgrade();
        // Runs at once when another thread aborted the signal since the check above.
        let Some(listener) = signal.add_abort_listener_or_run_guard(move || {
            if let Some(source) = source.upgrade() {
                abort(&listener_controller, &source);
            }
        }) else {
            break;
        };
        listeners.push(listener);
    }

    CombinedAbortSignal {
        signal: Some(controller.signal().clone()),
        cleanup: Mutex::new(listeners),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_js::abort::AbortReason;

    #[test]
    fn combines_present_signals() {
        assert!(combine_abort_signals(&[None, None]).signal.is_none());

        let first = AbortController::new();
        let first_signal = first.signal().clone();
        let single = combine_abort_signals(&[None, Some(&first_signal)]);
        assert!(
            single
                .signal
                .as_ref()
                .is_some_and(|signal| signal.ptr_eq(&first_signal))
        );

        let second = AbortController::new();
        let second_signal = second.signal().clone();
        let combined = combine_abort_signals(&[Some(&first_signal), Some(&second_signal)]);
        let reason = AbortReason::value("second");
        second.abort(Some(reason.clone()));
        assert!(
            combined
                .signal
                .as_ref()
                .and_then(AbortSignal::reason)
                .is_some_and(|combined| combined.ptr_eq(&reason))
        );

        let third = AbortController::new();
        let third_signal = third.signal().clone();
        let fourth = AbortController::new();
        let fourth_signal = fourth.signal().clone();
        let cleaned = combine_abort_signals(&[Some(&third_signal), Some(&fourth_signal)]);
        cleaned.cleanup();
        third.abort(None);
        assert!(!cleaned.signal.as_ref().is_some_and(AbortSignal::aborted));
    }

    #[tokio::test]
    async fn a_dropped_combined_signal_removes_its_listeners_from_the_sources() {
        let first = AbortController::new();
        let second = AbortController::new();
        let work = {
            let combined = combine_abort_signals(&[Some(first.signal()), Some(second.signal())]);
            async move {
                let _combined = combined;
                std::future::pending::<()>().await;
            }
        };
        assert_eq!(first.signal().listener_count(), 1);
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(10), work).await;
        assert!(timed_out.is_err());
        assert_eq!(first.signal().listener_count(), 0);
        assert_eq!(second.signal().listener_count(), 0);
    }
}
