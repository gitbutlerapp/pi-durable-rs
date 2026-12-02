//! Port of packages/telemetry/test/store.test.ts at upstream 0b251093e.
//!
//! `vi.spyOn` on `Date.now` and `performance.now` is `store_conformance::spy_on_clock`, and dropping the spy at the end
//! of a test is upstream's `afterEach(() => vi.restoreAllMocks())`. A test that spies on the clock runs alone in its own
//! process (`store_conformance::in_own_process` says why).

use std::convert::Infallible;
use std::sync::Arc;

use futures::future::BoxFuture;
use pi_telemetry::{
    AttributeValue, InMemoryTelemetryContext, MetricQuery, RecordedTelemetryEvent,
    RecordedTelemetryMeasurement, SpanAttributes, SpanError, SpanLink, SpanOptions, SpanStatus,
    StoredSpan, StoredSpanEvent, StoredTrace, TelemetryContext, TelemetryContextExt,
    TelemetryPropagation, TelemetrySpan, TelemetryStore, TraceQuery, telemetry_now,
};

use crate::store_conformance::{StoreFixture, in_own_process, spy_on_clock};

struct InMemoryStoreFixture {
    context: Arc<InMemoryTelemetryContext>,
}

impl StoreFixture for InMemoryStoreFixture {
    fn context(&self) -> Arc<dyn TelemetryContext> {
        self.context.clone()
    }

    fn store(&self) -> &dyn TelemetryStore {
        &*self.context
    }

    fn flush(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn async_dispose(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn in_memory_store_fixture() -> BoxFuture<'static, Box<dyn StoreFixture>> {
    Box::pin(async {
        let context = InMemoryTelemetryContext::new();
        Box::new(InMemoryStoreFixture { context }) as Box<dyn StoreFixture>
    })
}

crate::telemetry_store_conformance!(
    in_memory_telemetry_store_conformance,
    in_memory_store_fixture
);

fn attributes<const N: usize>(entries: [(&str, AttributeValue); N]) -> SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn done<T>(value: T) -> Result<T, Infallible> {
    Ok(value)
}

mod in_memory_store_snapshots {
    use super::*;

    #[tokio::test]
    async fn records_wall_clock_boundaries_and_relative_event_times_without_changing_normalized_event_snapshots()
     {
        if !in_own_process(concat!(
            module_path!(),
            "::records_wall_clock_boundaries_and_relative_event_times_without_changing_normalized_event_snapshots"
        )) {
            return;
        }
        let clock = spy_on_clock();
        clock.date_now(1000.0);
        clock.performance_now(100.0);
        let telemetry = InMemoryTelemetryContext::new();
        let (recorder, clock_ref) = (&telemetry, &clock);
        let id = telemetry
            .start_span(SpanOptions::new("timed"), |span| async move {
                let carrier = recorder.inject(&*span).unwrap();
                let id = format!(
                    "{}:{}",
                    carrier["pi-memory-scope"], carrier["pi-memory-span"]
                );
                clock_ref.performance_now(110.0);
                span.add_event("event", Some(&attributes([("count", 1.into())])))
                    .unwrap();
                clock_ref.performance_now(125.0);
                done(id)
            })
            .await
            .unwrap();
        assert_eq!(
            telemetry.get_trace(&id).await.unwrap(),
            Some(StoredTrace {
                trace_id: id.clone(),
                spans: vec![StoredSpan {
                    id: id.clone(),
                    trace_id: id.clone(),
                    parent_id: None,
                    name: "timed".to_owned(),
                    started_ms: 1000.0,
                    ended_ms: 1025.0,
                    attributes: SpanAttributes::new(),
                    events: vec![StoredSpanEvent {
                        name: "event".to_owned(),
                        time_ms: 10.0,
                        attributes: attributes([("count", 1.into())]),
                    }],
                    links: vec![],
                    status: SpanStatus::Ok,
                }],
            })
        );
        assert_eq!(
            telemetry.get_spans()[0].events,
            [RecordedTelemetryEvent {
                name: "event".to_owned(),
                attributes: attributes([("count", 1.into())]),
            }]
        );
        let snapshot = serde_json::to_value(&telemetry.get_spans()[0]).unwrap();
        assert!(snapshot.get("startedMs").is_none());
    }

    #[tokio::test]
    async fn stamps_starts_with_telemetrynow_spans_of_one_millisecond_apart_to_the_microsecond_in_their_order()
     {
        if !in_own_process(concat!(
            module_path!(),
            "::stamps_starts_with_telemetrynow_spans_of_one_millisecond_apart_to_the_microsecond_in_their_order"
        )) {
            return;
        }
        let clock = spy_on_clock();
        clock.date_now(1000.0);
        clock.performance_now(100.0);
        let telemetry = InMemoryTelemetryContext::new();
        let clock_ref = &clock;
        telemetry
            .start_span(SpanOptions::new("first"), |_| async move {
                clock_ref.performance_now(100.25);
                done(())
            })
            .await
            .unwrap();
        telemetry
            .start_span(SpanOptions::new("second"), |_| async move {
                clock_ref.performance_now(100.5);
                done(())
            })
            .await
            .unwrap();
        let spans: Vec<StoredSpan> = telemetry
            .find_traces(&TraceQuery::default())
            .await
            .unwrap()
            .traces
            .into_iter()
            .flat_map(|trace| trace.spans)
            .collect();
        assert_eq!(
            spans
                .iter()
                .map(|span| (span.name.as_str(), span.started_ms, span.ended_ms))
                .collect::<Vec<_>>(),
            [("second", 1000.25, 1000.5), ("first", 1000.0, 1000.25)]
        );
    }

    #[tokio::test]
    async fn maps_raw_metric_measurements_to_count_one_rows_without_exposing_private_timing_in_getmetrics()
     {
        if !in_own_process(concat!(
            module_path!(),
            "::maps_raw_metric_measurements_to_count_one_rows_without_exposing_private_timing_in_getmetrics"
        )) {
            return;
        }
        let clock = spy_on_clock();
        clock.date_now(20_001.0);
        let telemetry = InMemoryTelemetryContext::new();
        let metrics = telemetry.metrics().unwrap();
        metrics.counter("calls", None).add(2.0, None).unwrap();
        metrics.counter("calls", None).add(3.0, None).unwrap();
        assert_eq!(
            telemetry
                .find_metrics(&MetricQuery {
                    name: "calls".to_owned(),
                    ..MetricQuery::default()
                })
                .await
                .unwrap()
                .iter()
                .map(|row| (row.interval_ms, row.count, row.sum))
                .collect::<Vec<_>>(),
            [(20_000.0, 1.0, 2.0), (20_000.0, 1.0, 3.0)]
        );
        let measurement = |value: f64| RecordedTelemetryMeasurement {
            kind: pi_telemetry::metrics::MetricKind::Counter,
            name: "calls".to_owned(),
            description: None,
            unit: None,
            boundaries: None,
            value,
            attributes: SpanAttributes::new(),
            context: None,
        };
        assert_eq!(
            telemetry.get_metrics(),
            [measurement(2.0), measurement(3.0)]
        );
    }

    #[tokio::test]
    async fn detaches_link_attributes_and_error_details() {
        let telemetry = InMemoryTelemetryContext::new();
        let target: Arc<dyn TelemetrySpan> = telemetry
            .start_span(SpanOptions::new("target"), |span| async move { done(span) })
            .await
            .unwrap();
        let options = SpanOptions {
            links: vec![SpanLink {
                context: target,
                attributes: Some(attributes([("tags", vec!["original"].into())])),
            }],
            ..SpanOptions::new("source")
        };
        telemetry
            .start_span(options, |span| async move {
                span.set_status(&SpanStatus::Error {
                    error: Some(SpanError {
                        name: "Expected".to_owned(),
                        message: "original".to_owned(),
                    }),
                });
                done(())
            })
            .await
            .unwrap();
        let mut trace = telemetry
            .find_traces(&TraceQuery {
                name: Some("source".to_owned()),
                ..TraceQuery::default()
            })
            .await
            .unwrap()
            .traces
            .remove(0);
        let span = &mut trace.spans[0];
        span.links[0]
            .attributes
            .as_mut()
            .unwrap()
            .insert("tags".to_owned(), vec!["changed"].into());
        if let SpanStatus::Error { error: Some(error) } = &mut span.status {
            error.message = "changed".to_owned();
        }
        let fresh = telemetry
            .get_trace(&trace.trace_id)
            .await
            .unwrap()
            .unwrap()
            .spans
            .remove(0);
        assert_eq!(
            fresh.links[0]
                .attributes
                .as_ref()
                .and_then(|attributes| attributes.get("tags")),
            Some(&vec!["original"].into())
        );
        assert_eq!(
            fresh.status,
            SpanStatus::Error {
                error: Some(SpanError {
                    name: "Expected".to_owned(),
                    message: "original".to_owned(),
                }),
            }
        );
    }
}

mod telemetrynow {
    use super::*;

    #[test]
    fn counts_sub_millisecond_steps_of_the_monotonic_clock_while_the_wall_clock_stays_in_its_millisecond()
     {
        if !in_own_process(concat!(
            module_path!(),
            "::counts_sub_millisecond_steps_of_the_monotonic_clock_while_the_wall_clock_stays_in_its_millisecond"
        )) {
            return;
        }
        let clock = spy_on_clock();
        clock.date_now(50_000.0);
        clock.performance_now(1000.25);
        let first = telemetry_now();
        clock.performance_now(1000.2504);
        assert!((telemetry_now() - first).abs() < 5e-7);
        clock.performance_now(1000.7512);
        assert!((telemetry_now() - first - 0.501).abs() < 5e-7);
        assert_eq!((telemetry_now() * 1000.0).fract(), 0.0);
    }

    #[test]
    fn follows_a_step_of_the_wall_clock_set_or_a_sleep_the_monotonic_clock_did_not_count_past_10_ms()
     {
        if !in_own_process(concat!(
            module_path!(),
            "::follows_a_step_of_the_wall_clock_set_or_a_sleep_the_monotonic_clock_did_not_count_past_10_ms"
        )) {
            return;
        }
        // Far from the anchor any earlier call left: anchored anew, at the wall clock's millisecond.
        let clock = spy_on_clock();
        clock.date_now(80_000.0);
        clock.performance_now(1000.0);
        assert_eq!(telemetry_now(), 80_000.0);
        clock.performance_now(1003.5);
        clock.date_now(80_005.0);
        // Within 10 ms the anchored clock keeps its own spacing.
        assert_eq!(telemetry_now(), 80_003.5);
        clock.performance_now(1004.0);
        clock.date_now(3_650_004.0);
        assert_eq!(telemetry_now(), 3_650_004.0);
        clock.performance_now(1004.125);
        assert_eq!(telemetry_now(), 3_650_004.125);
    }
}
