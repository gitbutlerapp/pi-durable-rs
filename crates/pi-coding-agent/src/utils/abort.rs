//! Port of packages/coding-agent/src/utils/abort.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `abortReason` makes an `Error` named `AbortError`; Rust has no plain `Error` with a settable name, so it is a
//!   `DomException` with the same name and message, as in pi-ai's utils/abort.rs.
//! - `raceWithAbortSignal` drops the operation when the signal wins. A dropped Rust future stops, so there is no
//!   abandoned promise whose rejection must be observed. Work that must outlive the wait runs on its own tokio task.

use std::future::Future;

use pi_js::abort::{AbortController, AbortReason, AbortSignal, DomException};

fn abort_reason(signal: &AbortSignal) -> AbortReason {
    if let Some(reason) = signal.reason() {
        return reason;
    }
    AbortReason::error(DomException::new("The operation was aborted", "AbortError"))
}

/// Normalize an optional public signal without imposing a deadline.
pub fn operation_signal(signal: Option<&AbortSignal>) -> AbortSignal {
    match signal {
        Some(signal) => signal.clone(),
        None => AbortController::new().signal().clone(),
    }
}

/// Stop waiting on abort while observing the abandoned operation through settlement.
pub async fn race_with_abort_signal<T, E>(
    operation: impl Future<Output = Result<T, E>>,
    signal: Option<&AbortSignal>,
) -> Result<T, E>
where
    E: From<AbortReason>,
{
    let Some(signal) = signal else {
        return operation.await;
    };
    if signal.aborted() {
        return Err(abort_reason(signal).into());
    }
    tokio::select! {
        biased;
        result = operation => result,
        () = signal.wait() => Err(abort_reason(signal).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Failed(AbortReason);

    impl From<AbortReason> for Failed {
        fn from(reason: AbortReason) -> Self {
            Self(reason)
        }
    }

    #[tokio::test]
    async fn race_returns_the_operation_result_until_the_signal_aborts() {
        let ok = race_with_abort_signal(async { Ok::<u8, Failed>(1) }, None).await;
        assert_eq!(ok.unwrap(), 1);

        let controller = AbortController::new();
        let signal = controller.signal().clone();
        let ok = race_with_abort_signal(async { Ok::<u8, Failed>(2) }, Some(&signal)).await;
        assert_eq!(ok.unwrap(), 2);

        let pending =
            race_with_abort_signal(std::future::pending::<Result<u8, Failed>>(), Some(&signal));
        let stop = AbortReason::value("stop");
        controller.abort(Some(stop.clone()));
        assert!(pending.await.unwrap_err().0.ptr_eq(&stop));

        let already = race_with_abort_signal(async { Ok::<u8, Failed>(1) }, Some(&signal)).await;
        assert!(already.unwrap_err().0.ptr_eq(&stop));
    }

    #[test]
    fn operation_signal_keeps_a_given_signal_or_makes_a_new_one() {
        let controller = AbortController::new();
        assert!(operation_signal(Some(controller.signal())).ptr_eq(controller.signal()));
        let fresh = operation_signal(None);
        assert!(!fresh.aborted());
        assert!(!fresh.ptr_eq(controller.signal()));
    }

    #[test]
    fn abort_reason_defaults_to_an_abort_error() {
        let controller = AbortController::new();
        let reason = abort_reason(controller.signal());
        let error = reason.as_error().unwrap();
        assert_eq!(error.to_string(), "The operation was aborted");
    }
}
