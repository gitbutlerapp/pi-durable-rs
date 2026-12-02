//! Port of packages/ai/src/utils/abort.ts at upstream 0b251093e.
//!
//! `AbortController` and `AbortSignal` are the JavaScript globals, `pi_js::abort`, the one signal type chord, pi-ai
//! and pi-durable share.
//!
//! Deviations:
//! - `abortReason` makes an `Error` named `AbortError`; Rust has no plain `Error` with a settable name, so it is a
//!   `DomException` with the same name and message.
//! - `raceWithAbortSignal` drops the operation when the signal wins. A dropped Rust future stops, so there is no
//!   abandoned promise left whose rejection must be observed.
//! - Upstream's abort listener rejects the race synchronously, before the operation's `then` callback can run. An
//!   operation that aborts the signal and finishes in the same poll (an OAuth refresh that sees the caller cancel)
//!   therefore loses to the signal, as it does upstream.

use std::future::Future;

use pi_js::abort::{AbortController, AbortReason, AbortSignal, DomException};

fn abort_reason(signal: &AbortSignal) -> AbortReason {
    if let Some(reason) = signal.reason() {
        return reason;
    }
    AbortReason::error(DomException::new("The operation was aborted", "AbortError"))
}

/// Create an operation-local signal for public APIs whose signal is optional.
pub fn operation_signal(signal: Option<&AbortSignal>) -> AbortSignal {
    match signal {
        Some(signal) => signal.clone(),
        None => AbortController::new().signal().clone(),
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
        // A signal that aborted while the operation finished: upstream's listener settled the race first.
        result = operation => match signal.aborted() {
            true => Err(abort_reason(signal).into()),
            false => result,
        },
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
        let controller = AbortController::new();
        let signal = controller.signal().clone();
        let ok = race_with_abort_signal(async { Ok::<u8, Failed>(1) }, &signal).await;
        assert_eq!(ok.unwrap(), 1);

        let pending = race_with_abort_signal(std::future::pending::<Result<u8, Failed>>(), &signal);
        let stop = AbortReason::value("stop");
        controller.abort(Some(stop.clone()));
        assert!(pending.await.unwrap_err().0.ptr_eq(&stop));

        let already = race_with_abort_signal(async { Ok::<u8, Failed>(1) }, &signal).await;
        assert!(already.unwrap_err().0.ptr_eq(&stop));
    }

    #[tokio::test]
    async fn race_rejects_when_the_operation_aborts_the_signal_and_finishes_in_one_poll() {
        let controller = AbortController::new();
        let signal = controller.signal().clone();
        let operation = async {
            controller.abort(None);
            Ok::<u8, Failed>(1)
        };
        let error = race_with_abort_signal(operation, &signal)
            .await
            .unwrap_err();
        let exception = error.0.downcast_ref::<DomException>().unwrap();
        assert_eq!(exception.name, "AbortError");
    }

    #[test]
    fn operation_signal_keeps_a_given_signal_or_makes_a_new_one() {
        let controller = AbortController::new();
        assert_eq!(
            operation_signal(Some(controller.signal())),
            *controller.signal()
        );
        assert!(!operation_signal(None).aborted());
    }
}
