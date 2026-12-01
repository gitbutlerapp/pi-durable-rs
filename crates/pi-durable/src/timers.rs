//! Port of packages/durable/src/timers.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `setTimeout` is a task on the current tokio runtime that sleeps, then calls the callback; disarming aborts the
//!   task. A tokio timer never keeps a process alive, so every timer is what an unreferenced Node timer is, and the
//!   native timer declines no background timer: Rust never runs in Cloudflare Workers.
//! - A host `setTimer` that throws returns `Err` with the thrown value.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pi_js::AbortReason;

use crate::types::{Disarm, SetTimer, SetTimerOptions, TimerCallback};

/// Longest delay `setTimeout` supports; a longer one is waited for in several steps.
const MAX_TIMER_DELAY: f64 = 2_147_483_647.0;

/// The default `HarnessOptions.setTimer`: a tokio sleep, waiting out delays beyond `setTimeout`'s limit in steps.
/// Needs a tokio runtime.
pub fn native_timer(callback: TimerCallback, delay_ms: f64, _options: SetTimerOptions) -> Disarm {
    // `setTimeout` treats NaN and negative delays as 0.
    let delay_ms = if delay_ms.is_nan() {
        0.0
    } else {
        delay_ms.max(0.0)
    };
    let handle = tokio::spawn(async move {
        let mut remaining = delay_ms;
        while remaining > MAX_TIMER_DELAY {
            tokio::time::sleep(Duration::from_millis(MAX_TIMER_DELAY as u64)).await;
            remaining -= MAX_TIMER_DELAY;
        }
        // `setTimeout` waits whole milliseconds.
        tokio::time::sleep(Duration::from_millis(remaining as u64)).await;
        callback();
    });
    Box::new(move || handle.abort())
}

/// `native_timer` as a host `SetTimer`.
pub fn native_set_timer() -> SetTimer {
    Arc::new(|callback, delay_ms, options| Ok(Some(native_timer(callback, delay_ms, options))))
}

/// The error reported when the host declines a foreground timer, upstream's plain `Error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("HarnessOptions.setTimer declined a timer that paces work; using setTimeout")]
pub struct DeclinedTimer;

/// Where `Timers` reports a host timer failure.
pub type ReportTimerError = Arc<dyn Fn(AbortReason) + Send + Sync>;

/// Timers the Session and Harness arm through the host's `setTimer`.
#[derive(Clone)]
pub struct Timers {
    arm: Option<SetTimer>,
    report: ReportTimerError,
    reported: Arc<AtomicBool>,
}

impl Timers {
    /// A timer that paces or resumes work; when the host throws or declines it, the native timer arms it instead.
    pub fn foreground(&self, callback: TimerCallback, delay_ms: f64) -> Disarm {
        let options = SetTimerOptions { background: false };
        let Some(arm) = &self.arm else {
            return native_timer(callback, delay_ms, options);
        };
        // The host gets the callback; it is shared so the fallback can still call it when the host declines.
        let shared = Arc::new(parking_lot::Mutex::new(Some(callback)));
        let host_callback = {
            let shared = shared.clone();
            Box::new(move || {
                if let Some(callback) = shared.lock().take() {
                    callback();
                }
            })
        };
        match arm(host_callback, delay_ms, options) {
            Ok(Some(disarm)) => return disarm,
            Ok(None) => self.fall_back(AbortReason::error(DeclinedTimer)),
            Err(error) => self.fall_back(error),
        }
        let fallback = Box::new(move || {
            if let Some(callback) = shared.lock().take() {
                callback();
            }
        });
        native_timer(fallback, delay_ms, options)
    }

    /// A timer that only frees memory; `None` when the host declines it.
    pub fn background(&self, callback: TimerCallback, delay_ms: f64) -> Option<Disarm> {
        let options = SetTimerOptions { background: true };
        let Some(arm) = &self.arm else {
            return Some(native_timer(callback, delay_ms, options));
        };
        match arm(callback, delay_ms, options) {
            Ok(disarm) => disarm,
            Err(error) => {
                (self.report)(error);
                None
            }
        }
    }

    fn fall_back(&self, error: AbortReason) {
        if self.reported.swap(true, Ordering::SeqCst) {
            return;
        }
        (self.report)(error);
    }
}

/// Wrap a host `setTimer`. A foreground timer must fire, or work stalls: one the host throws on or declines is armed
/// with the native timer, and the first such failure is reported. A background one the host throws on is reported and
/// declined.
pub fn host_timers(set_timer: Option<SetTimer>, report: ReportTimerError) -> Timers {
    Timers {
        arm: set_timer,
        report,
        reported: Arc::new(AtomicBool::new(false)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    fn counter() -> (Arc<Mutex<u32>>, TimerCallback) {
        let count = Arc::new(Mutex::new(0));
        let inner = count.clone();
        (count, Box::new(move || *inner.lock() += 1))
    }

    fn reports() -> (Arc<Mutex<Vec<String>>>, ReportTimerError) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let inner = seen.clone();
        (
            seen,
            Arc::new(move |error: AbortReason| inner.lock().push(error.to_string())),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn native_timers_fire_once_and_disarm() {
        let (count, callback) = counter();
        let _disarm = native_timer(callback, 50.0, SetTimerOptions { background: false });
        tokio::time::sleep(Duration::from_millis(49)).await;
        assert_eq!(*count.lock(), 0);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(*count.lock(), 1);

        let (count, callback) = counter();
        let disarm = native_timer(callback, 50.0, SetTimerOptions { background: true });
        disarm();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*count.lock(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn declined_foreground_timers_fall_back_and_report_once() {
        let (seen, report) = reports();
        let declining: SetTimer = Arc::new(|_, _, _| Ok(None));
        let timers = host_timers(Some(declining), report);
        let (count, callback) = counter();
        let _first = timers.foreground(callback, 10.0);
        let (_, callback) = counter();
        let _second = timers.foreground(callback, 10.0);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(*count.lock(), 1);
        assert_eq!(
            *seen.lock(),
            vec![
                "HarnessOptions.setTimer declined a timer that paces work; using setTimeout"
                    .to_owned()
            ]
        );
        let (_, callback) = counter();
        assert!(timers.background(callback, 10.0).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn throwing_hosts_are_reported() {
        let (seen, report) = reports();
        let throwing: SetTimer = Arc::new(|_, _, _| Err(AbortReason::value("host down")));
        let timers = host_timers(Some(throwing), report);
        let (count, callback) = counter();
        let _disarm = timers.foreground(callback, 0.0);
        let (_, callback) = counter();
        assert!(timers.background(callback, 0.0).is_none());
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(*count.lock(), 1);
        assert_eq!(
            *seen.lock(),
            vec!["host down".to_owned(), "host down".to_owned()]
        );
    }
}
