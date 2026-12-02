//! Port of packages/telemetry/test/conformance.test.ts at upstream 0b251093e.
//!
//! Upstream registers one `it` per case of `createTelemetryAdapterConformance`, in a `describe` per group. Rust tests
//! cannot be registered at runtime, so each case has its own test, named by its group and title, which runs the case
//! of that group and title.

use std::sync::Arc;

use futures::future::BoxFuture;
use pi_telemetry::metrics::TelemetryMetrics;
use pi_telemetry::testing::{
    TelemetryAdapterConformanceCase, TelemetryAdapterFixture, TelemetryAdapterFixtureFactory,
    create_telemetry_adapter_conformance,
};
use pi_telemetry::{
    InMemoryTelemetryContext, RecordedTelemetryMeasurement, RecordedTelemetrySpan,
    TelemetryContext, TelemetryPropagation,
};

struct InMemoryFixture {
    context: Arc<InMemoryTelemetryContext>,
}

impl TelemetryAdapterFixture for InMemoryFixture {
    fn context(&self) -> Arc<dyn TelemetryContext> {
        self.context.clone()
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        Some(self.context.clone())
    }

    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        Some(self.context.clone())
    }

    fn get_metrics(&self) -> Option<BoxFuture<'_, Vec<RecordedTelemetryMeasurement>>> {
        Some(Box::pin(async { self.context.get_metrics() }))
    }

    fn get_spans(&self) -> BoxFuture<'_, Vec<RecordedTelemetrySpan>> {
        Box::pin(async { self.context.get_spans() })
    }

    fn async_dispose(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn conformance() -> Vec<TelemetryAdapterConformanceCase> {
    let factory: TelemetryAdapterFixtureFactory = Arc::new(|| {
        let context = InMemoryTelemetryContext::new();
        Box::pin(async move {
            Arc::new(InMemoryFixture { context }) as Arc<dyn TelemetryAdapterFixture>
        })
    });
    create_telemetry_adapter_conformance(factory)
}

/// Runs the case of `group` titled `name`: upstream's `it(testCase.name, () => testCase.run())`.
async fn run(group: &str, name: &str) {
    let conformance = conformance();
    let test_case = conformance
        .iter()
        .find(|candidate| candidate.group == group && candidate.name == name)
        .unwrap_or_else(|| panic!("no conformance case {group}: {name}"));
    test_case.run().await;
}

mod inmemorytelemetrycontext_conformance {
    use super::*;
    use pi_telemetry::{
        AttributeValue, RecordedTelemetryEvent, SpanAttributes, SpanOptions, TelemetryContextExt,
    };
    use std::convert::Infallible;

    #[test]
    fn registers_every_case_of_the_suite() {
        let names: Vec<(String, String)> = conformance()
            .into_iter()
            .map(|case| (case.group, case.name))
            .collect();
        assert_eq!(names.len(), 14);
    }

    mod capabilities {
        use super::*;

        #[tokio::test]
        async fn carries_adapter_capabilities_through_contexts_and_spans() {
            run(
                "capabilities",
                "carries adapter capabilities through contexts and spans",
            )
            .await;
        }
    }

    mod metrics {
        use super::*;

        #[tokio::test]
        async fn records_ordered_measurements_and_optional_histogram_exemplars() {
            run(
                "metrics",
                "records ordered measurements and optional histogram exemplars",
            )
            .await;
        }

        #[tokio::test]
        async fn copies_instrument_metadata_and_measurement_attributes() {
            run(
                "metrics",
                "copies instrument metadata and measurement attributes",
            )
            .await;
        }
    }

    mod links {
        use super::*;

        #[tokio::test]
        async fn records_initial_and_late_links_without_changing_parents() {
            run(
                "links",
                "records initial and late links without changing parents",
            )
            .await;
        }

        #[tokio::test]
        async fn ignores_links_added_after_source_settlement() {
            run("links", "ignores links added after source settlement").await;
        }
    }

    mod propagation {
        use super::*;

        #[tokio::test]
        async fn roundtrips_parent_identity_through_json_without_retaining_the_carrier() {
            run(
                "propagation",
                "roundtrips parent identity through JSON without retaining the carrier",
            )
            .await;
        }

        #[tokio::test]
        async fn absent_and_unknown_carriers_produce_recorded_roots() {
            run(
                "propagation",
                "absent and unknown carriers produce recorded roots",
            )
            .await;
        }

        #[tokio::test]
        async fn propagates_across_fresh_adapters_and_multiple_hops() {
            run(
                "propagation",
                "propagates across fresh adapters and multiple hops",
            )
            .await;
        }
    }

    mod callback_lifecycle {
        use super::*;

        #[tokio::test]
        async fn admits_once_synchronously_and_preserves_the_result() {
            run(
                "callback lifecycle",
                "admits once synchronously and preserves the result",
            )
            .await;
        }

        #[tokio::test]
        async fn preserves_synchronous_and_asynchronous_rejection_values() {
            run(
                "callback lifecycle",
                "preserves synchronous and asynchronous rejection values",
            )
            .await;
        }
    }

    mod status {
        use super::*;

        #[tokio::test]
        async fn uses_last_explicit_status_without_automatic_overwrite() {
            run(
                "status",
                "uses last explicit status without automatic overwrite",
            )
            .await;
        }
    }

    mod recording {
        use super::*;

        #[tokio::test]
        async fn merges_attributes_and_records_ordered_events() {
            run("recording", "merges attributes and records ordered events").await;
        }

        #[tokio::test]
        async fn makes_calls_after_settlement_inert() {
            run("recording", "makes calls after settlement inert").await;
        }
    }

    mod parentage {
        use super::*;

        #[tokio::test]
        async fn records_nested_and_concurrent_child_relationships() {
            run(
                "parentage",
                "records nested and concurrent child relationships",
            )
            .await;
        }
    }

    #[tokio::test]
    async fn returns_detached_snapshots_without_exposing_mutable_recording_state() {
        let context = InMemoryTelemetryContext::new();
        let recorder = &context;
        let options = SpanOptions {
            attributes: Some(SpanAttributes::from([(
                "tags".to_owned(),
                AttributeValue::from(vec!["initial"]),
            )])),
            ..SpanOptions::new("snapshot")
        };
        let (open_settled, open_end_sequence) = context
            .start_span(options, |span| async move {
                span.add_event(
                    "event",
                    Some(&SpanAttributes::from([(
                        "value".to_owned(),
                        AttributeValue::from(1),
                    )])),
                )
                .unwrap();
                let spans = recorder.get_spans();
                let open = spans.first();
                Ok::<_, Infallible>((
                    open.map(|open| open.settled),
                    open.and_then(|open| open.end_sequence),
                ))
            })
            .await
            .unwrap();

        assert_eq!(open_settled, Some(false));
        assert_eq!(open_end_sequence, None);
        let mut spans = context.get_spans();
        let first = &mut spans[0];
        assert!(first.settled);
        assert_eq!(first.end_sequence, Some(1));
        first
            .attributes
            .insert("tags".to_owned(), AttributeValue::from(vec!["mutated"]));
        first.events[0]
            .attributes
            .insert("value".to_owned(), AttributeValue::from(2));

        let second = &context.get_spans()[0];
        assert_eq!(
            second.attributes,
            SpanAttributes::from([("tags".to_owned(), AttributeValue::from(vec!["initial"]))])
        );
        assert_eq!(
            second.events,
            [RecordedTelemetryEvent {
                name: "event".to_owned(),
                attributes: SpanAttributes::from([("value".to_owned(), AttributeValue::from(1))]),
            }]
        );
    }
}
