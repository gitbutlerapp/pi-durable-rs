//! Port of packages/ai/test/event-stream.test.ts at upstream 0b251093e.
//!
//! Upstream reads `durationMs` off the message object it pushed, which the stream sets in place. Rust events are
//! values, so the timed message is read from the stream's result.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use pi_ai::types::{AssistantMessage, AssistantMessageEvent, StopReason};
use pi_ai::utils::event_stream::{AssistantMessageEventStream, EventStream};

// Regression tests for https://github.com/earendil-works/pi/issues/9055
mod eventstream {
    use super::*;

    #[tokio::test]
    async fn drains_buffered_events_in_order_and_ignores_events_pushed_after_completion() {
        let stream = EventStream::<i32, i32>::new(|event| *event == 3, |event| *event);
        stream.push(1);
        stream.push(2);
        stream.push(3);
        stream.push(4);

        assert_eq!(stream.result().await, 3);

        let mut events = Vec::new();
        let mut iterator = stream.iter();
        while let Some(event) = iterator.next().await {
            events.push(event);
        }
        assert_eq!(events, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn preserves_order_when_events_arrive_after_buffered_draining_starts() {
        let stream = EventStream::<i32, i32>::new(|_| false, |event| *event);
        stream.push(1);
        stream.push(2);

        let mut iterator = stream.iter();
        assert_eq!(iterator.next().await, Some(1));

        stream.push(3);
        assert_eq!(iterator.next().await, Some(2));
        assert_eq!(iterator.next().await, Some(3));

        stream.end(Some(3));
        assert_eq!(iterator.next().await, None);
    }

    #[tokio::test]
    async fn delivers_events_to_waiting_consumers_in_registration_order() {
        let stream = EventStream::<i32, i32>::new(|_| false, |event| *event);
        let mut first_iterator = stream.iter();
        let mut second_iterator = stream.iter();
        let first_event = first_iterator.next();
        let second_event = second_iterator.next();

        stream.push(1);
        stream.push(2);

        assert_eq!(first_event.await, Some(1));
        assert_eq!(second_event.await, Some(2));
    }

    #[tokio::test]
    async fn drains_buffered_events_after_end_and_resolves_the_explicit_result() {
        let stream = EventStream::<i32, String>::new(|_| false, |event| event.to_string());
        stream.push(1);
        stream.push(2);
        stream.end(Some("complete".to_owned()));

        assert_eq!(stream.result().await, "complete");

        let mut events = Vec::new();
        let mut iterator = stream.iter();
        while let Some(event) = iterator.next().await {
            events.push(event);
        }
        assert_eq!(events, vec![1, 2]);
    }

    #[tokio::test]
    async fn wakes_all_waiting_consumers_when_ended_without_a_result() {
        let stream = EventStream::<i32, i32>::new(|_| false, |event| *event);
        let mut first_iterator = stream.iter();
        let mut second_iterator = stream.iter();
        let first_event = first_iterator.next();
        let second_event = second_iterator.next();

        stream.end(None);

        assert_eq!(first_event.await, None);
        assert_eq!(second_event.await, None);
    }
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64
}

fn message(timestamp: f64, duration_ms: Option<f64>) -> AssistantMessage {
    AssistantMessage {
        api: "openai-responses".to_owned(),
        provider: "openai".to_owned(),
        model: "m".to_owned(),
        stop_reason: StopReason::Stop,
        timestamp,
        duration_ms,
        ..AssistantMessage::default()
    }
}

fn done(message: AssistantMessage) -> AssistantMessageEvent {
    AssistantMessageEvent::Done {
        reason: StopReason::Stop,
        message,
    }
}

async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// The stream's final message, when it has one.
fn settled_result(stream: &AssistantMessageEventStream) -> Option<AssistantMessage> {
    stream.result().now_or_never()
}

mod assistantmessageeventstream_timing {
    use super::*;

    #[tokio::test]
    async fn sets_durationms_on_the_final_done_or_error_message_of_a_response_it_saw_start() {
        let done_stream = AssistantMessageEventStream::new();
        let answer = message(now_ms(), None);
        sleep(20).await;
        done_stream.push(done(answer));
        let answer = done_stream.result().await;
        assert!(answer.duration_ms.expect("timed") >= 15.0);
        let mut iterator = done_stream.iter();
        match iterator.next().await {
            Some(AssistantMessageEvent::Done { message, .. }) => {
                assert_eq!(message.duration_ms, answer.duration_ms)
            }
            other => panic!("expected done, got {other:?}"),
        }

        let failed = AssistantMessageEventStream::new();
        let error = AssistantMessage {
            stop_reason: StopReason::Error,
            ..message(now_ms(), None)
        };
        failed.push(AssistantMessageEvent::Error {
            reason: StopReason::Error,
            error,
        });
        assert!(failed.result().await.duration_ms.expect("timed") >= 0.0);

        let ended = AssistantMessageEventStream::new();
        let result = message(now_ms(), None);
        ended.end(Some(result));
        assert!(ended.result().await.duration_ms.expect("timed") >= 0.0);
    }

    #[tokio::test]
    async fn keeps_an_existing_duration_so_a_forwarding_stream_keeps_the_inner_measurement() {
        let outer = AssistantMessageEventStream::new();
        sleep(20).await;
        let inner = AssistantMessageEventStream::new();
        let answer = message(now_ms(), None);
        inner.push(done(answer));
        let answer = inner.result().await;
        let measured = answer.duration_ms;
        outer.push(done(answer));
        assert_eq!(outer.result().await.duration_ms, measured);
        assert!(measured.expect("timed") < 20.0);

        let preset = AssistantMessageEventStream::new();
        preset.push(done(message(now_ms(), Some(1234.0))));
        assert_eq!(preset.result().await.duration_ms, Some(1234.0));
    }

    #[test]
    fn leaves_a_message_untimed_when_it_started_before_the_stream_such_as_a_fetched_deferred_result()
     {
        let fetched = message(now_ms() - 60_000.0, None);
        let stream = AssistantMessageEventStream::new();
        stream.push(done(fetched));
        assert_eq!(settled_result(&stream).expect("a result").duration_ms, None);
    }

    #[test]
    fn does_not_time_a_message_pushed_after_the_stream_completed() {
        let stream = AssistantMessageEventStream::new();
        stream.push(done(message(now_ms(), None)));
        let late = message(now_ms(), None);
        stream.push(done(late));
        let mut iterator = stream.iter();
        let first = iterator.next().now_or_never().flatten();
        assert!(matches!(first, Some(AssistantMessageEvent::Done { .. })));
        // The late event was dropped untimed: the stream holds no second event.
        stream.end(None);
        assert_eq!(iterator.next().now_or_never().flatten(), None);
    }
}
