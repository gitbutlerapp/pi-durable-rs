//! Port of packages/ai/src/utils/sleep.ts at upstream 0b251093e.

use std::time::Duration;

use pi_js::abort::{AbortReason, AbortSignal};

/// Waits `ms` milliseconds; fails with the signal's reason when it aborts first or already has.
pub async fn sleep(ms: f64, signal: &AbortSignal) -> Result<(), AbortReason> {
    signal.throw_if_aborted()?;
    // setTimeout treats a negative or NaN delay as 0.
    let delay = if ms.is_finite() && ms > 0.0 {
        Duration::from_secs_f64(ms / 1000.0)
    } else {
        Duration::ZERO
    };
    tokio::select! {
        () = tokio::time::sleep(delay) => Ok(()),
        () = signal.wait() => signal.throw_if_aborted(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_js::abort::{AbortController, DomException};

    #[tokio::test]
    async fn sleeps_until_the_delay_or_the_abort() {
        let controller = AbortController::new();
        assert!(sleep(1.0, controller.signal()).await.is_ok());
        let signal = controller.signal().clone();
        let slept = sleep(60_000.0, &signal);
        controller.abort(None);
        let reason = slept.await.unwrap_err();
        assert_eq!(
            reason
                .downcast_ref::<DomException>()
                .map(|error| error.name.as_str()),
            Some("AbortError")
        );
    }
}
