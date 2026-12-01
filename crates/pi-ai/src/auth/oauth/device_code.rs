//! Port of packages/ai/src/auth/oauth/device-code.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The deadline uses tokio's clock (`tokio::time::Instant`) instead of `Date.now()`, so paused test time drives
//!   both the timers and the deadline, as vitest's fake timers drive both upstream.
//! - `poll` is a `FnMut` that returns a boxed future; a poll that throws is an `Err`.

use std::time::Duration;

use futures::future::BoxFuture;
use tokio::time::Instant;

use crate::auth::types::{AuthError, auth_error};
use pi_js::abort::AbortSignal;

const CANCEL_MESSAGE: &str = "Login cancelled";
const TIMEOUT_MESSAGE: &str = "Device flow timed out";
const SLOW_DOWN_TIMEOUT_MESSAGE: &str = "Device flow timed out after one or more slow_down responses. This is often caused by clock drift in WSL or VM environments. Please sync or restart the VM clock and try again.";
const MINIMUM_INTERVAL_MS: f64 = 1000.0;
// RFC 8628 section 3.2: if the authorization server omits `interval`, the client must use 5 seconds.
const DEFAULT_POLL_INTERVAL_SECONDS: f64 = 5.0;
// RFC 8628 section 3.5: `slow_down` means the polling interval must increase by 5 seconds.
const SLOW_DOWN_INTERVAL_INCREMENT_MS: f64 = 5000.0;

#[derive(Clone, Debug, PartialEq)]
pub enum OAuthDeviceCodePollResult<T> {
    Pending,
    SlowDown { interval_seconds: Option<f64> },
    Failed { message: String },
    Complete { value: T },
}

pub type OAuthDeviceCodePollFn<T> =
    Box<dyn FnMut() -> BoxFuture<'static, Result<OAuthDeviceCodePollResult<T>, AuthError>> + Send>;

pub struct OAuthDeviceCodePollOptions<T> {
    pub interval_seconds: Option<f64>,
    pub expires_in_seconds: Option<f64>,
    pub wait_before_first_poll: bool,
    pub poll: OAuthDeviceCodePollFn<T>,
    pub signal: AbortSignal,
}

pub async fn abortable_sleep(
    ms: f64,
    signal: &AbortSignal,
    cancel_message: &str,
) -> Result<(), AuthError> {
    if signal.aborted() {
        return Err(auth_error(cancel_message));
    }
    let duration = Duration::from_secs_f64(ms.max(0.0) / 1000.0);
    tokio::select! {
        _ = tokio::time::sleep(duration) => Ok(()),
        _ = signal.wait() => Err(auth_error(cancel_message)),
    }
}

/// Milliseconds left until `deadline`; infinite without one.
fn remaining_ms(deadline: Option<Instant>) -> f64 {
    match deadline {
        Some(deadline) => {
            let now = Instant::now();
            if deadline > now {
                (deadline - now).as_secs_f64() * 1000.0
            } else {
                -((now - deadline).as_secs_f64() * 1000.0)
            }
        }
        None => f64::INFINITY,
    }
}

pub async fn poll_oauth_device_code_flow<T>(
    mut options: OAuthDeviceCodePollOptions<T>,
) -> Result<T, AuthError> {
    let deadline = options.expires_in_seconds.and_then(|seconds| {
        let ms = seconds * 1000.0;
        if !ms.is_finite() {
            // Infinity has no deadline; -Infinity and NaN end the flow at once, as `Date.now() < deadline` is false.
            return (ms <= 0.0 || ms.is_nan()).then(Instant::now);
        }
        Instant::now().checked_add(Duration::from_secs_f64(ms.max(0.0) / 1000.0))
    });
    let mut interval_ms = MINIMUM_INTERVAL_MS.max(
        (options
            .interval_seconds
            .unwrap_or(DEFAULT_POLL_INTERVAL_SECONDS)
            * 1000.0)
            .floor(),
    );

    let mut slow_down_responses = 0;
    if options.wait_before_first_poll {
        let remaining = remaining_ms(deadline);
        if remaining > 0.0 {
            abortable_sleep(interval_ms.min(remaining), &options.signal, CANCEL_MESSAGE).await?;
        }
    }

    while remaining_ms(deadline) > 0.0 {
        if options.signal.aborted() {
            return Err(auth_error(CANCEL_MESSAGE));
        }

        let result = (options.poll)().await?;
        match result {
            OAuthDeviceCodePollResult::Complete { value } => return Ok(value),
            OAuthDeviceCodePollResult::Failed { message } => return Err(auth_error(message)),
            OAuthDeviceCodePollResult::SlowDown { interval_seconds } => {
                slow_down_responses += 1;
                // Use the server-provided interval when given (GitHub reports the new required minimum
                // in `interval`); trusting only a client-tracked value risks polling early forever under
                // WSL/VM clock drift. Otherwise apply RFC 8628 section 3.5: increase by 5 seconds.
                interval_ms = match interval_seconds {
                    Some(seconds) if seconds.is_finite() && seconds > 0.0 => {
                        MINIMUM_INTERVAL_MS.max((seconds * 1000.0).floor())
                    }
                    _ => MINIMUM_INTERVAL_MS.max(interval_ms + SLOW_DOWN_INTERVAL_INCREMENT_MS),
                };
            }
            OAuthDeviceCodePollResult::Pending => {}
        }

        let remaining = remaining_ms(deadline);
        if remaining <= 0.0 {
            break;
        }

        abortable_sleep(interval_ms.min(remaining), &options.signal, CANCEL_MESSAGE).await?;
    }

    Err(auth_error(if slow_down_responses > 0 {
        SLOW_DOWN_TIMEOUT_MESSAGE
    } else {
        TIMEOUT_MESSAGE
    }))
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn times_out_at_the_deadline() {
        let error = poll_oauth_device_code_flow::<String>(OAuthDeviceCodePollOptions {
            interval_seconds: Some(2.0),
            expires_in_seconds: Some(5.0),
            wait_before_first_poll: false,
            poll: Box::new(|| async { Ok(OAuthDeviceCodePollResult::Pending) }.boxed()),
            signal: pi_js::abort::AbortController::new().signal().clone(),
        })
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), TIMEOUT_MESSAGE);
    }
}
