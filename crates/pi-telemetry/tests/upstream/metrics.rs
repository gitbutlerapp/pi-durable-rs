//! Port of packages/telemetry/test/metrics.test.ts at upstream 0b251093e.
//!
//! The `expectTypeOf` and `@ts-expect-error` checks are TypeScript compile-time checks with no Rust counterpart (the
//! pi-telemetry crate header and metrics.rs say why); the runtime assertions of each case are ported.

use std::convert::Infallible;

use pi_telemetry::{
    AttributeValue, SpanAttributes, TelemetrySchemaDefinition, define_telemetry_schema,
};
use serde_json::json;

fn attributes<const N: usize>(entries: [(&str, AttributeValue); N]) -> SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn schema(value: serde_json::Value) -> TelemetrySchemaDefinition {
    define_telemetry_schema(serde_json::from_value(value).expect("a telemetry schema"))
}

fn traffic() -> TelemetrySchemaDefinition {
    schema(json!({
        "version": 1,
        "spans": {},
        "metrics": {
            "network.bytes": {
                "kind": "counter",
                "description": "Encoded bytes",
                "unit": "By",
                "attributes": {
                    "direction": {
                        "type": "string",
                        "values": ["in", "out"],
                        "required": true,
                        "description": "Direction",
                        "cardinality": "low",
                    },
                },
            },
            "network.active": { "kind": "upDownCounter", "description": "Open links", "attributes": {} },
        },
    }))
}

fn latency() -> TelemetrySchemaDefinition {
    schema(json!({
        "version": 1,
        "spans": {},
        "metrics": {
            "call.duration": {
                "kind": "histogram",
                "description": "Call duration",
                "unit": "ms",
                "boundaries": [1, 10, 100],
                "attributes": { "method": { "type": "string", "required": false, "description": "Method" } },
            },
        },
    }))
}

mod metrics {
    use super::*;
    use pi_telemetry::metrics::MetricKind;
    use pi_telemetry::{
        HistogramOptions, InMemoryTelemetryContext, InstrumentOptions, NOOP_TELEMETRY_CONTEXT,
        NOOP_TELEMETRY_METRICS, SpanOptions, TelemetryContextExt, create_typed_metrics,
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn binds_schema_names_kinds_metadata_and_exact_measurement_attributes() {
        let traffic = traffic();
        let latency = latency();
        let adapter = InMemoryTelemetryContext::new();
        let metrics = Arc::new(create_typed_metrics(adapter.clone(), &[&traffic, &latency]));
        metrics
            .counter("network.bytes")
            .add(128.0, Some(&attributes([("direction", "out".into())])))
            .unwrap();
        metrics
            .up_down_counter("network.active")
            .add(1.0, None)
            .unwrap();
        metrics
            .up_down_counter("network.active")
            .add(-1.0, None)
            .unwrap();
        let typed = metrics.clone();
        adapter
            .start_span(SpanOptions::new("request"), |span| async move {
                typed
                    .histogram("call.duration")
                    .record(
                        12.0,
                        Some(&attributes([("method", "read".into())])),
                        Some(&*span),
                    )
                    .unwrap();
                typed
                    .histogram("call.duration")
                    .record(13.0, None, None)
                    .unwrap();
                typed
                    .histogram("call.duration")
                    .record(14.0, None, Some(&*span))
                    .unwrap();
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
        let measurements = adapter.get_metrics();
        let spans = adapter.get_spans();
        assert_eq!(measurements[0].kind, MetricKind::Counter);
        assert_eq!(measurements[0].name, "network.bytes");
        assert_eq!(
            measurements[0].description.as_deref(),
            Some("Encoded bytes")
        );
        assert_eq!(measurements[0].unit.as_deref(), Some("By"));
        assert_eq!(measurements[0].value, 128.0);
        assert_eq!(
            measurements[0].attributes,
            attributes([("direction", "out".into())])
        );
        assert_eq!(measurements[3].kind, MetricKind::Histogram);
        assert_eq!(measurements[3].boundaries, Some(vec![1.0, 10.0, 100.0]));
        assert_eq!(measurements[3].context.as_ref(), Some(&spans[0].context));
        assert_eq!(measurements[4].context, None);
        assert_eq!(measurements[5].context.as_ref(), Some(&spans[0].context));
        assert!(pi_js::to_string(&traffic).is_ok());
    }

    #[test]
    fn requires_histogram_attributes_when_the_schema_declares_them() {
        let schema = schema(json!({
            "version": 1,
            "spans": {},
            "metrics": {
                "required": {
                    "kind": "histogram",
                    "description": "Required tag",
                    "attributes": {
                        "cache": { "type": "boolean", "required": true, "description": "Cache hit" },
                    },
                },
            },
        }));
        let adapter = InMemoryTelemetryContext::new();
        let metrics = create_typed_metrics(adapter.clone(), &[&schema]);
        metrics
            .histogram("required")
            .record(1.0, Some(&attributes([("cache", true.into())])), None)
            .unwrap();
        let measurements = adapter.get_metrics();
        assert_eq!(measurements.len(), 1);
        assert_eq!(measurements[0].description.as_deref(), Some("Required tag"));
        assert_eq!(
            measurements[0].attributes,
            attributes([("cache", true.into())])
        );
    }

    #[tokio::test]
    async fn returns_detached_measurement_snapshots_including_exemplars_and_boundaries() {
        let telemetry = InMemoryTelemetryContext::new();
        let histogram = pi_telemetry::metrics::TelemetryMetrics::histogram(
            &*telemetry,
            "duration",
            Some(&HistogramOptions {
                boundaries: Some(vec![1.0, 2.0]),
                ..HistogramOptions::default()
            }),
        );
        telemetry
            .start_span(SpanOptions::new("request"), |span| async move {
                histogram
                    .record(
                        1.0,
                        Some(&attributes([("tags", vec!["original"].into())])),
                        Some(&*span),
                    )
                    .unwrap();
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
        let mut measurement = telemetry.get_metrics()[0].clone();
        let Some(context) = measurement.context.as_mut() else {
            panic!("Expected measurement context")
        };
        context.insert("pi-memory-span".to_owned(), "999".to_owned());
        measurement.boundaries.as_mut().unwrap().push(3.0);
        measurement
            .attributes
            .insert("tags".to_owned(), vec!["mutated"].into());
        let fresh = &telemetry.get_metrics()[0];
        assert_eq!(fresh.boundaries, Some(vec![1.0, 2.0]));
        assert_eq!(
            fresh.attributes,
            attributes([("tags", vec!["original"].into())])
        );
        assert_eq!(
            fresh.context.as_ref(),
            Some(&telemetry.get_spans()[0].context)
        );
    }

    #[test]
    fn shares_frozen_no_op_instruments() {
        let options = InstrumentOptions {
            unit: Some("By".to_owned()),
            ..InstrumentOptions::default()
        };
        let histogram_options = HistogramOptions::from(&options);
        let attributes = attributes([("direction", "out".into())]);
        let counter = NOOP_TELEMETRY_METRICS.counter("bytes", Some(&options));
        let active = NOOP_TELEMETRY_METRICS.up_down_counter("active", Some(&options));
        let histogram = NOOP_TELEMETRY_METRICS.histogram("duration", Some(&histogram_options));
        assert!(Arc::ptr_eq(
            &counter,
            &NOOP_TELEMETRY_METRICS.counter("other", None)
        ));
        // `Object.isFrozen` on the instruments: they have no state to change.
        counter.add(1.0, Some(&attributes)).unwrap();
        active.add(-1.0, Some(&attributes)).unwrap();
        histogram
            .record(1.0, Some(&attributes), Some(&**NOOP_TELEMETRY_CONTEXT))
            .unwrap();
    }
}
