//! Port of packages/ai/test/oauth-device-code.test.ts at upstream 0b251093e.
//!
//! vitest's fake timers are tokio's paused clock. Poll times are milliseconds since the test's start, where upstream
//! records `Date.now()` after setting the system time to 2026-03-09T00:00:00Z.

use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::auth::oauth::device_code::{
    OAuthDeviceCodePollOptions, OAuthDeviceCodePollResult, poll_oauth_device_code_flow,
};
use pi_ai::auth::types::auth_error;
use pi_js::abort::{AbortController, AbortSignal};
use tokio::task::JoinHandle;
use tokio::time::Instant;

fn never_aborted_signal() -> AbortSignal {
    AbortController::new().signal().clone()
}

/// Let spawned tasks run until they wait on a timer, as a JavaScript promise runs its synchronous part at once.
async fn run_pending_tasks() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

/// `vi.advanceTimersByTimeAsync(ms)`: move the paused clock and let woken tasks run.
async fn advance_timers_by_time(ms: u64) {
    run_pending_tasks().await;
    tokio::time::advance(Duration::from_millis(ms)).await;
    run_pending_tasks().await;
}

type PollTimes = Arc<Mutex<Vec<u64>>>;

fn record(poll_times: &PollTimes, start: Instant) -> usize {
    let mut times = poll_times.lock();
    times.push(start.elapsed().as_millis() as u64);
    times.len()
}

/// Polls that return `results` in order and fail on an extra poll.
fn scripted(
    poll_times: &PollTimes,
    start: Instant,
    results: Vec<OAuthDeviceCodePollResult<String>>,
) -> pi_ai::auth::oauth::device_code::OAuthDeviceCodePollFn<String> {
    let poll_times = poll_times.clone();
    let mut results = results.into_iter();
    Box::new(move || {
        record(&poll_times, start);
        let result = results.next();
        async move { result.ok_or_else(|| auth_error("Unexpected extra poll")) }.boxed()
    })
}

async fn resolved(result: JoinHandle<Result<String, pi_ai::auth::types::AuthError>>) -> String {
    assert!(result.is_finished(), "the flow has not settled yet");
    result.await.unwrap().unwrap()
}

mod oauth_device_code_polling {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn polls_immediately_and_returns_the_completed_value() {
        let start = Instant::now();
        let poll_times = PollTimes::default();
        let times = poll_times.clone();
        let poll = Box::new(move || {
            let count = record(&times, start);
            async move {
                Ok(if count == 1 {
                    OAuthDeviceCodePollResult::Pending
                } else {
                    OAuthDeviceCodePollResult::Complete {
                        value: "token".to_owned(),
                    }
                })
            }
            .boxed()
        });

        let result_promise =
            tokio::spawn(poll_oauth_device_code_flow(OAuthDeviceCodePollOptions {
                interval_seconds: Some(2.0),
                expires_in_seconds: Some(30.0),
                wait_before_first_poll: false,
                poll,
                signal: never_aborted_signal(),
            }));

        advance_timers_by_time(0).await;
        assert_eq!(*poll_times.lock(), [0]);

        advance_timers_by_time(1999).await;
        assert_eq!(*poll_times.lock(), [0]);

        advance_timers_by_time(1).await;
        assert_eq!(resolved(result_promise).await, "token");
        assert_eq!(*poll_times.lock(), [0, 2000]);
    }

    #[tokio::test(start_paused = true)]
    async fn can_wait_before_the_first_poll() {
        let start = Instant::now();
        let poll_times = PollTimes::default();
        let result_promise =
            tokio::spawn(poll_oauth_device_code_flow(OAuthDeviceCodePollOptions {
                interval_seconds: Some(2.0),
                expires_in_seconds: Some(30.0),
                wait_before_first_poll: true,
                poll: scripted(
                    &poll_times,
                    start,
                    vec![OAuthDeviceCodePollResult::Complete {
                        value: "token".to_owned(),
                    }],
                ),
                signal: never_aborted_signal(),
            }));

        advance_timers_by_time(1999).await;
        assert_eq!(*poll_times.lock(), Vec::<u64>::new());

        advance_timers_by_time(1).await;
        assert_eq!(resolved(result_promise).await, "token");
        assert_eq!(*poll_times.lock(), [2000]);
    }

    #[tokio::test(start_paused = true)]
    async fn increases_the_interval_by_5_seconds_after_slow_down_without_a_server_interval() {
        let start_time = Instant::now();
        let poll_times = PollTimes::default();
        let result_promise =
            tokio::spawn(poll_oauth_device_code_flow(OAuthDeviceCodePollOptions {
                interval_seconds: Some(2.0),
                expires_in_seconds: Some(900.0),
                wait_before_first_poll: false,
                poll: scripted(
                    &poll_times,
                    start_time,
                    vec![
                        OAuthDeviceCodePollResult::SlowDown {
                            interval_seconds: None,
                        },
                        OAuthDeviceCodePollResult::Complete {
                            value: "token".to_owned(),
                        },
                    ],
                ),
                signal: never_aborted_signal(),
            }));

        advance_timers_by_time(0).await;
        assert_eq!(*poll_times.lock(), [0]);

        advance_timers_by_time(6999).await;
        assert_eq!(*poll_times.lock(), [0]);

        advance_timers_by_time(1).await;
        assert_eq!(resolved(result_promise).await, "token");
        assert_eq!(*poll_times.lock(), [0, 7000]);
    }

    #[tokio::test(start_paused = true)]
    async fn honors_a_server_provided_slow_down_interval() {
        let start_time = Instant::now();
        let poll_times = PollTimes::default();
        let result_promise =
            tokio::spawn(poll_oauth_device_code_flow(OAuthDeviceCodePollOptions {
                interval_seconds: Some(2.0),
                expires_in_seconds: Some(900.0),
                wait_before_first_poll: false,
                poll: scripted(
                    &poll_times,
                    start_time,
                    vec![
                        OAuthDeviceCodePollResult::SlowDown {
                            interval_seconds: Some(30.0),
                        },
                        OAuthDeviceCodePollResult::Complete {
                            value: "token".to_owned(),
                        },
                    ],
                ),
                signal: never_aborted_signal(),
            }));

        advance_timers_by_time(0).await;
        assert_eq!(*poll_times.lock(), [0]);

        advance_timers_by_time(29999).await;
        assert_eq!(*poll_times.lock(), [0]);

        advance_timers_by_time(1).await;
        assert_eq!(resolved(result_promise).await, "token");
        assert_eq!(*poll_times.lock(), [0, 30000]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancels_an_in_flight_wait() {
        let controller = AbortController::new();

        let result_promise = tokio::spawn(poll_oauth_device_code_flow::<String>(
            OAuthDeviceCodePollOptions {
                interval_seconds: Some(5.0),
                expires_in_seconds: Some(30.0),
                wait_before_first_poll: false,
                poll: Box::new(|| async { Ok(OAuthDeviceCodePollResult::Pending) }.boxed()),
                signal: controller.signal().clone(),
            },
        ));

        controller.abort(None);
        let error = result_promise.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("Login cancelled"));
    }
}
