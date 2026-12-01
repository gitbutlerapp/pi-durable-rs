//! Port of packages/ai/src/utils/abort-signals.ts at upstream 0b251093e.

use crate::utils::abort::{AbortController, AbortListenerId, AbortSignal};

pub struct CombinedAbortSignal {
    pub signal: Option<AbortSignal>,
    cleanup: Vec<(AbortSignal, AbortListenerId)>,
}

impl CombinedAbortSignal {
    /// Removes the listeners the combined signal added to its sources.
    pub fn cleanup(&self) {
        for (signal, listener) in &self.cleanup {
            signal.remove_listener(*listener);
        }
    }
}

pub fn combine_abort_signals(signals: &[Option<&AbortSignal>]) -> CombinedAbortSignal {
    let active_signals: Vec<&AbortSignal> = signals.iter().flatten().copied().collect();
    if active_signals.is_empty() {
        return CombinedAbortSignal {
            signal: None,
            cleanup: Vec::new(),
        };
    }
    if active_signals.len() == 1 {
        return CombinedAbortSignal {
            signal: Some(active_signals[0].clone()),
            cleanup: Vec::new(),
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
        let listener = signal.add_listener(move |reason| {
            if !listener_controller.signal().aborted() {
                listener_controller.abort(Some(reason.clone()));
            }
        });
        listeners.push((signal.clone(), listener));
    }

    CombinedAbortSignal {
        signal: Some(controller.signal()),
        cleanup: listeners,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::abort::AbortReason;

    #[test]
    fn combines_present_signals() {
        assert!(combine_abort_signals(&[None, None]).signal.is_none());

        let first = AbortController::new();
        let first_signal = first.signal();
        let single = combine_abort_signals(&[None, Some(&first_signal)]);
        assert!(
            single
                .signal
                .as_ref()
                .is_some_and(|signal| signal.ptr_eq(&first_signal))
        );

        let second = AbortController::new();
        let second_signal = second.signal();
        let combined = combine_abort_signals(&[Some(&first_signal), Some(&second_signal)]);
        second.abort(Some(AbortReason::new("Error", "second")));
        assert_eq!(
            combined.signal.as_ref().and_then(AbortSignal::reason),
            Some(AbortReason::new("Error", "second"))
        );

        let third = AbortController::new();
        let third_signal = third.signal();
        let fourth = AbortController::new();
        let fourth_signal = fourth.signal();
        let cleaned = combine_abort_signals(&[Some(&third_signal), Some(&fourth_signal)]);
        cleaned.cleanup();
        third.abort(None);
        assert!(!cleaned.signal.as_ref().is_some_and(AbortSignal::aborted));
    }
}
