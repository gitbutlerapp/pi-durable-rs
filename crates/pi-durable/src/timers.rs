//! Port of packages/durable/src/timers.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `setTimeout` is a task on the current tokio runtime that sleeps, then calls the callback; disarming aborts the
//!   task; off a core, on a thread with no runtime, the timer sleeps on a thread of its own, which disarming wakes, so
//!   the thread ends and drops the callback at once, as `clearTimeout` releases it. A tokio timer never keeps a process
//!   alive, so every timer is what an unreferenced Node timer is, and the native timer declines no background timer:
//!   Rust never runs in Cloudflare Workers.
//! - A host `setTimer` that throws returns `Err` with the thrown value.
//! - `setTimeout`'s delay rules (1 ms for NaN or a delay below 1, whole fractional delays) are `set_timeout`.
//! - A timer armed on a core thread (`session::core_thread`) calls back on it: the native timer sleeps on the core's own
//!   runtime, as `setTimeout` fires on the event loop that always runs, never on the runtime the Session was opened on,
//!   which its caller may keep idle; a host timer that fires on another thread calls back on the core too
//!   (`CoreHandle::enter`). A timer disarmed after it fired but before its callback ran does not call back, as a
//!   cleared JavaScript timer does not.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pi_js::AbortReason;

use crate::session::core_thread::CoreHandle;
use crate::types::{Disarm, SetTimer, SetTimerOptions, TimerCallback};

/// Longest delay `setTimeout` supports; a longer one is waited for in several steps.
const MAX_TIMER_DELAY: f64 = 2_147_483_647.0;

/// The default `HarnessOptions.setTimer`: a tokio sleep, waiting out delays beyond `setTimeout`'s limit in steps.
/// Sleeps on the core's runtime, else on the current one, else on a thread of its own, as `setTimeout` always fires.
pub fn native_timer(callback: TimerCallback, delay_ms: f64, _options: SetTimerOptions) -> Disarm {
    let core = CoreHandle::current();
    let (callback, disarmed) = core_callback(callback);
    let flag = disarmed.clone();
    let fire = async move {
        sleep(delay_ms).await;
        if !flag.load(Ordering::SeqCst) {
            callback();
        }
    };
    let runtime = match &core {
        Some(core) => Ok(core.runtime().clone()),
        None => tokio::runtime::Handle::try_current(),
    };
    let handle = match runtime {
        Ok(runtime) => runtime.spawn(fire),
        // Off a core, on a thread with no runtime (a Harness used without its core). The disarm wakes the thread,
        // which then ends and drops the callback, as `clearTimeout` releases it at once; a disarm dropped uncalled
        // leaves the timer armed.
        Err(_) => {
            let (cancel, cancelled) = futures::channel::oneshot::channel::<()>();
            std::thread::spawn(move || {
                if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                {
                    runtime.block_on(async move {
                        let cancelled = async move {
                            if cancelled.await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        };
                        tokio::select! {
                            () = fire => {}
                            () = cancelled => {}
                        }
                    });
                }
            });
            return Box::new(move || {
                disarmed.store(true, Ordering::SeqCst);
                let _ = cancel.send(());
            });
        }
    };
    Box::new(move || {
        disarmed.store(true, Ordering::SeqCst);
        handle.abort();
    })
}

/// `callback` as the core it was armed on runs it: on the core, as `CoreHandle::enter` runs a call, and not at all once the returned flag is set (the timer was disarmed on the core). Off a core thread, `callback`.
fn core_callback(callback: TimerCallback) -> (TimerCallback, Arc<AtomicBool>) {
    let disarmed = Arc::new(AtomicBool::new(false));
    let Some(core) = CoreHandle::current() else {
        return (callback, disarmed);
    };
    let flag = disarmed.clone();
    let wrapped: TimerCallback = Box::new(move || {
        let run = move || {
            if !flag.load(Ordering::SeqCst) {
                callback();
            }
        };
        core.enter(run);
    });
    (wrapped, disarmed)
}

/// A host timer's disarm that also keeps a queued callback from running.
fn disarming(disarm: Disarm, disarmed: Arc<AtomicBool>) -> Disarm {
    Box::new(move || {
        disarmed.store(true, Ordering::SeqCst);
        disarm();
    })
}

/// Waits out `delay_ms`, in steps of at most `MAX_TIMER_DELAY`.
async fn sleep(delay_ms: f64) {
    // `Math.max(0, NaN)` is NaN, which `set_timeout` turns into 1 ms like any delay below 1.
    let mut remaining = if delay_ms.is_nan() {
        delay_ms
    } else {
        delay_ms.max(0.0)
    };
    while remaining > MAX_TIMER_DELAY {
        set_timeout(MAX_TIMER_DELAY).await;
        remaining -= MAX_TIMER_DELAY;
    }
    set_timeout(remaining).await;
}

/// Waits as Node's `setTimeout(callback, delayMs)` does before it calls back. Node turns a delay that is NaN, below 1
/// or above `MAX_TIMER_DELAY` into 1 ms, keeps a fractional delay, and fires only once the whole delay has passed on
/// its millisecond clock: 1.7 ms fires after 2 ms, never after 1.
async fn set_timeout(delay_ms: f64) {
    let delay_ms = if (1.0..=MAX_TIMER_DELAY).contains(&delay_ms) {
        delay_ms
    } else {
        1.0
    };
    tokio::time::sleep(Duration::from_millis(delay_ms.ceil() as u64)).await;
}

/// `native_timer` as a host `SetTimer`.
pub fn native_set_timer() -> SetTimer {
    Arc::new(|callback, delay_ms, options| Ok(Some(native_timer(callback, delay_ms, options))))
}

/// Rust only, for tests: a host `SetTimer` whose timers sleep on `runtime` and call back on the core that armed them.
/// The native timers of a Session sleep on its core's runtime, whose clock a test cannot pause; a test that pauses its
/// own runtime's clock passes this, so the Session's timers follow that clock.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn timer_on(runtime: tokio::runtime::Handle) -> SetTimer {
    Arc::new(move |callback, delay_ms, _options| {
        let handle = runtime.spawn(async move {
            sleep(delay_ms).await;
            callback();
        });
        Ok(Some(Box::new(move || handle.abort()) as Disarm))
    })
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
        let (callback, disarmed) = core_callback(callback);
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
            Ok(Some(disarm)) => return disarming(disarm, disarmed),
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
        let (callback, disarmed) = core_callback(callback);
        match arm(callback, delay_ms, options) {
            Ok(disarm) => disarm.map(|disarm| disarming(disarm, disarmed)),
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

    /// Node's `setTimeout` fires a delay below 1 ms, NaN or a negative delay after 1 ms, and a fractional delay
    /// only after the whole of it.
    #[tokio::test(start_paused = true)]
    async fn native_timers_never_fire_early() {
        let options = SetTimerOptions { background: false };
        async fn advance(ms: u64) {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
        }
        for delay in [0.0, -5.0, f64::NAN, 0.4] {
            let (count, callback) = counter();
            let _disarm = native_timer(callback, delay, options);
            advance(0).await;
            assert_eq!(*count.lock(), 0, "delay {delay} fired at once");
            advance(1).await;
            assert_eq!(*count.lock(), 1, "delay {delay}");
        }
        let (count, callback) = counter();
        let _disarm = native_timer(callback, 1.7, options);
        advance(1).await;
        assert_eq!(*count.lock(), 0, "1.7 ms fired after 1 ms");
        advance(1).await;
        assert_eq!(*count.lock(), 1);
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
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(*count.lock(), 1);
        assert_eq!(
            *seen.lock(),
            vec!["host down".to_owned(), "host down".to_owned()]
        );
    }

    /// Sends on its channel when dropped.
    struct DropSignal(std::sync::mpsc::Sender<()>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    /// `clearTimeout` releases a timer and its callback at once: a disarmed native timer armed off a core on a thread
    /// with no runtime ends its thread and drops its callback long before its delay of a minute.
    #[test]
    fn a_disarmed_native_timer_without_a_runtime_drops_its_callback_at_once() {
        let (dropped, drops) = std::sync::mpsc::channel();
        let captured = Arc::new(DropSignal(dropped));
        let weak = Arc::downgrade(&captured);
        let disarm = native_timer(
            Box::new(move || {
                let _captured = captured;
                panic!("a disarmed timer does not fire");
            }),
            60_000.0,
            SetTimerOptions { background: false },
        );
        disarm();
        drops
            .recv_timeout(Duration::from_secs(10))
            .expect("the disarmed timer dropped its callback");
        assert!(weak.upgrade().is_none());
    }

    /// A native timer without a runtime fires, also when its disarm is dropped uncalled, as losing `clearTimeout`'s
    /// handle does not clear the timer.
    #[test]
    fn a_native_timer_without_a_runtime_fires_when_its_disarm_is_dropped() {
        let (fired, fires) = std::sync::mpsc::channel();
        drop(native_timer(
            Box::new(move || {
                let _ = fired.send(());
            }),
            1.0,
            SetTimerOptions { background: false },
        ));
        fires
            .recv_timeout(Duration::from_secs(10))
            .expect("the timer fired");
    }
}
