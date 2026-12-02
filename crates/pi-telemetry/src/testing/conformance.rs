//! Port of packages/telemetry/src/testing/conformance.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `node:assert/strict` is Rust's `assert!` family: a failed check panics. A case disposes its fixture when its test
//!   panics too, as `await using` does when the test throws.
//! - `strictEqual` on objects (capabilities, results, rejection values) compares `Arc` pointers.
//! - A JavaScript promise runs its callback at once, while a Rust future runs when polled. Where upstream checks what
//!   happens before the first `await` ("admits once synchronously", inert late children, the gated first child), the
//!   case polls the span's future once and checks then.
//! - Rust attributes have no `undefined` values: the `ignored: undefined` and `count: undefined` entries are left out,
//!   which is what every adapter records of them.
//! - The thrown values are [`Rejection`]s: an `Error` with a name and message, another object, or `undefined`.

use std::convert::Infallible;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use serde_json::json;

use crate::memory::RecordedTelemetrySpan;
use crate::metrics::{HistogramOptions, InstrumentOptions, MetricKind};
use crate::{
    AsSpanError, AttributeValue, NOOP_TELEMETRY_CONTEXT, SpanAttributes, SpanError, SpanLink,
    SpanOptions, SpanStatus, TelemetryCarrier, TelemetryContext, TelemetryContextExt,
    TelemetrySpan,
};

use super::types::{
    TelemetryAdapterConformanceCase, TelemetryAdapterFixture, TelemetryAdapterFixtureFactory,
};

type ConformanceTest =
    fn(Arc<dyn TelemetryAdapterFixture>, TelemetryAdapterFixtureFactory) -> BoxFuture<'static, ()>;

fn create_case(
    factory: &TelemetryAdapterFixtureFactory,
    group: &str,
    name: &str,
    test: ConformanceTest,
) -> TelemetryAdapterConformanceCase {
    let factory = factory.clone();
    TelemetryAdapterConformanceCase {
        group: group.to_owned(),
        name: name.to_owned(),
        runner: Box::new(move || {
            let factory = factory.clone();
            Box::pin(async move {
                let fixture = factory().await;
                let outcome = AssertUnwindSafe(test(fixture.clone(), factory))
                    .catch_unwind()
                    .await;
                fixture.async_dispose().await;
                if let Err(panic) = outcome {
                    resume_unwind(panic);
                }
            })
        }),
    }
}

fn find_span(spans: &[RecordedTelemetrySpan], name: &str) -> RecordedTelemetrySpan {
    let span = spans.iter().find(|candidate| candidate.name == name);
    span.unwrap_or_else(|| panic!("Expected recorded span {name}"))
        .clone()
}

/// A value a span callback throws.
#[derive(Debug)]
pub enum Rejection {
    /// A JavaScript `Error`.
    Error(SpanError),
    /// Any other object.
    Value(serde_json::Value),
    Undefined,
}

impl AsSpanError for Rejection {
    fn as_span_error(&self) -> Option<SpanError> {
        match self {
            Self::Error(error) => Some(error.clone()),
            Self::Value(_) | Self::Undefined => None,
        }
    }
}

fn error(message: &str) -> Arc<Rejection> {
    Arc::new(Rejection::Error(SpanError {
        name: "Error".to_owned(),
        message: message.to_owned(),
    }))
}

async fn rejects_with_same_value<T>(
    operation: impl Future<Output = Result<T, Arc<Rejection>>>,
    expected: &Arc<Rejection>,
) {
    match operation.await {
        Ok(_) => panic!("Expected operation to reject"),
        Err(error) => assert!(Arc::ptr_eq(&error, expected)),
    }
}

/// A callback's normal return.
fn done<T>(value: T) -> Result<T, Infallible> {
    Ok(value)
}

/// `strictEqual` on two capabilities: both absent or the same object.
fn same<T: ?Sized>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b)),
        _ => false,
    }
}

fn attributes<const N: usize>(entries: [(&str, AttributeValue); N]) -> SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

/// Creates runner-independent cases for the callback telemetry adapter contract.
pub fn create_telemetry_adapter_conformance(
    factory: TelemetryAdapterFixtureFactory,
) -> Vec<TelemetryAdapterConformanceCase> {
    vec![
        create_case(
            &factory,
            "capabilities",
            "carries adapter capabilities through contexts and spans",
            |fixture, _factory| Box::pin(carries_adapter_capabilities(fixture)),
        ),
        create_case(
            &factory,
            "metrics",
            "records ordered measurements and optional histogram exemplars",
            |fixture, _factory| Box::pin(records_ordered_measurements(fixture)),
        ),
        create_case(
            &factory,
            "metrics",
            "copies instrument metadata and measurement attributes",
            |fixture, _factory| Box::pin(copies_instrument_metadata(fixture)),
        ),
        create_case(
            &factory,
            "links",
            "records initial and late links without changing parents",
            |fixture, _factory| Box::pin(records_initial_and_late_links(fixture)),
        ),
        create_case(
            &factory,
            "links",
            "ignores links added after source settlement",
            |fixture, _factory| Box::pin(ignores_late_links(fixture)),
        ),
        create_case(
            &factory,
            "propagation",
            "roundtrips parent identity through JSON without retaining the carrier",
            |fixture, _factory| Box::pin(roundtrips_parent_identity(fixture)),
        ),
        create_case(
            &factory,
            "propagation",
            "absent and unknown carriers produce recorded roots",
            |fixture, _factory| Box::pin(absent_and_unknown_carriers(fixture)),
        ),
        create_case(
            &factory,
            "propagation",
            "propagates across fresh adapters and multiple hops",
            |fixture, factory| Box::pin(propagates_across_fresh_adapters(fixture, factory)),
        ),
        create_case(
            &factory,
            "callback lifecycle",
            "admits once synchronously and preserves the result",
            |fixture, _factory| Box::pin(admits_once_synchronously(fixture)),
        ),
        create_case(
            &factory,
            "callback lifecycle",
            "preserves synchronous and asynchronous rejection values",
            |fixture, _factory| Box::pin(preserves_rejection_values(fixture)),
        ),
        create_case(
            &factory,
            "status",
            "uses last explicit status without automatic overwrite",
            |fixture, _factory| Box::pin(uses_last_explicit_status(fixture)),
        ),
        create_case(
            &factory,
            "recording",
            "merges attributes and records ordered events",
            |fixture, _factory| Box::pin(merges_attributes_and_records_events(fixture)),
        ),
        create_case(
            &factory,
            "recording",
            "makes calls after settlement inert",
            |fixture, _factory| Box::pin(makes_calls_after_settlement_inert(fixture)),
        ),
        create_case(
            &factory,
            "parentage",
            "records nested and concurrent child relationships",
            |fixture, _factory| Box::pin(records_nested_and_concurrent_children(fixture)),
        ),
    ]
}

async fn carries_adapter_capabilities(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let context = fixture.context();
    let metrics = fixture.metrics().or_else(|| context.metrics());
    let propagation = fixture.propagation().or_else(|| context.propagation());
    let assert_capabilities = |context: &dyn TelemetryContext| {
        assert!(same(&context.metrics(), &metrics));
        assert!(same(&context.propagation(), &propagation));
    };
    let assert_capabilities = &assert_capabilities;
    assert_capabilities(&*context);
    let propagation = &propagation;
    let settled = context
        .start_span(SpanOptions::new("capabilities"), |span| async move {
            assert_capabilities(&*span);
            span.start_span(SpanOptions::new("capabilities.child"), |child| async move {
                assert_capabilities(&*child);
                done(())
            })
            .await
            .unwrap();
            if let Some(propagation) = propagation {
                let parent = propagation.extract(propagation.inject(&*span).as_ref());
                assert_capabilities(&*parent);
                parent
                    .start_span(
                        SpanOptions::new("capabilities.extracted"),
                        |extracted| async move {
                            assert_capabilities(&*extracted);
                            done(())
                        },
                    )
                    .await
                    .unwrap();
            }
            done(span)
        })
        .await
        .unwrap();
    settled
        .start_span(SpanOptions::new("capabilities.inert"), |inert| async move {
            assert_capabilities(&*inert);
            done(())
        })
        .await
        .unwrap();
}

async fn records_ordered_measurements(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let Some(metrics) = fixture.metrics() else {
        return;
    };
    assert!(
        fixture.get_metrics().is_some(),
        "Metrics fixtures require a normalized measurement reader"
    );
    let options = InstrumentOptions {
        description: Some("Encoded bytes".to_owned()),
        unit: Some("By".to_owned()),
    };
    metrics
        .counter("bytes", Some(&options))
        .add(12.0, Some(&attributes([("direction", "out".into())])))
        .unwrap();
    let active = metrics.up_down_counter("active", None);
    active.add(1.0, None).unwrap();
    active.add(-1.0, None).unwrap();
    let histogram = metrics.histogram(
        "duration",
        Some(&HistogramOptions {
            description: None,
            unit: Some("ms".to_owned()),
            boundaries: Some(vec![1.0, 10.0]),
        }),
    );
    let histogram = &histogram;
    fixture
        .context()
        .start_span(SpanOptions::new("measured"), |span| async move {
            histogram
                .record(
                    5.0,
                    Some(&attributes([("method", "read".into())])),
                    Some(&*span),
                )
                .unwrap();
            done(())
        })
        .await
        .unwrap();
    let measurements = fixture.get_metrics().unwrap().await;
    assert_eq!(
        measurements
            .iter()
            .map(|measurement| (
                measurement.kind,
                measurement.name.as_str(),
                measurement.value
            ))
            .collect::<Vec<_>>(),
        [
            (MetricKind::Counter, "bytes", 12.0),
            (MetricKind::UpDownCounter, "active", 1.0),
            (MetricKind::UpDownCounter, "active", -1.0),
            (MetricKind::Histogram, "duration", 5.0),
        ],
    );
    assert_eq!(
        measurements[0].attributes,
        attributes([("direction", "out".into())])
    );
    assert_eq!(
        measurements[0].description.as_deref(),
        Some("Encoded bytes")
    );
    assert_eq!(measurements[0].unit.as_deref(), Some("By"));
    assert_eq!(measurements[3].boundaries, Some(vec![1.0, 10.0]));
    assert_eq!(
        measurements[3].context,
        Some(find_span(&fixture.get_spans().await, "measured").context)
    );
}

async fn copies_instrument_metadata(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let Some(metrics) = fixture.metrics() else {
        return;
    };
    assert!(
        fixture.get_metrics().is_some(),
        "Metrics fixtures require a normalized measurement reader"
    );
    let mut options = HistogramOptions {
        description: Some("Original".to_owned()),
        unit: None,
        boundaries: Some(vec![1.0, 10.0]),
    };
    let histogram = metrics.histogram("snapshot", Some(&options));
    if let Some(boundaries) = &mut options.boundaries {
        boundaries.push(100.0);
    }
    options.description = Some("Changed".to_owned());
    let mut attributes = attributes([("tags", vec!["original"].into())]);
    histogram.record(-1.0, Some(&attributes), None).unwrap();
    if let Some(AttributeValue::StringArray(tags)) = attributes.get_mut("tags") {
        tags.push("changed".to_owned());
    }
    let measurements = fixture.get_metrics().unwrap().await;
    assert_eq!(measurements.len(), 1);
    assert_eq!(
        measurements[0].attributes,
        self::attributes([("tags", vec!["original"].into())])
    );
    assert_eq!(measurements[0].boundaries, Some(vec![1.0, 10.0]));
    assert_eq!(measurements[0].description.as_deref(), Some("Original"));
    assert_eq!(measurements[0].context, None);
}

async fn records_initial_and_late_links(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let context = fixture.context();
    let target = context
        .start_span(SpanOptions::new("target"), |span| async move { done(span) })
        .await
        .unwrap();
    let target_span = target.clone();
    let mut attributes = attributes([("reason", vec!["initial"].into())]);
    let options = SpanOptions {
        links: vec![SpanLink {
            context: target.clone(),
            attributes: Some(attributes.clone()),
        }],
        ..SpanOptions::new("linked")
    };
    let attributes = &mut attributes;
    context
        .start_span(options, |span| async move {
            if let Some(AttributeValue::StringArray(reason)) = attributes.get_mut("reason") {
                reason.push("mutated".to_owned());
            }
            span.add_link(&SpanLink {
                context: target_span,
                attributes: Some(self::attributes([("reason", "late".into())])),
            });
            span.add_link(&SpanLink::new(NOOP_TELEMETRY_CONTEXT.clone()));
            done(())
        })
        .await
        .unwrap();
    let spans = fixture.get_spans().await;
    let linked = find_span(&spans, "linked");
    assert_eq!(linked.parent_id, None);
    assert_eq!(linked.parent_context, None);
    assert_eq!(
        serde_json::to_value(&linked.links).unwrap(),
        json!([
            { "context": find_span(&spans, "target").context, "attributes": { "reason": ["initial"] } },
            { "context": find_span(&spans, "target").context, "attributes": { "reason": "late" } },
        ]),
    );
}

async fn ignores_late_links(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let source = fixture
        .context()
        .start_span(
            SpanOptions::new("link-source"),
            |span| async move { done(span) },
        )
        .await
        .unwrap();
    source.add_link(&SpanLink::new(source.clone()));
    assert_eq!(
        find_span(&fixture.get_spans().await, "link-source").links,
        []
    );
}

async fn roundtrips_parent_identity(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let Some(propagation) = fixture.propagation() else {
        return;
    };
    let propagation = &propagation;
    fixture
        .context()
        .start_span(SpanOptions::new("sender"), |span| async move {
            let carrier = propagation.inject(&*span);
            assert!(carrier.is_some());
            let mut wire: TelemetryCarrier =
                serde_json::from_str(&pi_js::to_string(&carrier).unwrap()).unwrap();
            let parent = propagation.extract(Some(&wire));
            for value in wire.values_mut() {
                *value = "mutated".to_owned();
            }
            parent
                .start_span(SpanOptions::new("receiver"), |_| async { done(42) })
                .await
                .unwrap();
            assert_eq!(propagation.inject(&*span), carrier);
            done(())
        })
        .await
        .unwrap();
    let spans = fixture.get_spans().await;
    assert_eq!(
        find_span(&spans, "receiver").parent_context,
        Some(find_span(&spans, "sender").context)
    );
}

async fn absent_and_unknown_carriers(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let Some(propagation) = fixture.propagation() else {
        return;
    };
    assert_eq!(propagation.inject(&**NOOP_TELEMETRY_CONTEXT), None);
    let carriers: [Option<TelemetryCarrier>; 3] = [
        None,
        Some(TelemetryCarrier::new()),
        Some(TelemetryCarrier::from([(
            "unknown".to_owned(),
            "format".to_owned(),
        )])),
    ];
    for (index, carrier) in carriers.iter().enumerate() {
        let context = propagation.extract(carrier.as_ref());
        assert_eq!(
            context
                .start_span(SpanOptions::new(format!("fallback-{index}")), |_| async {
                    done(42)
                })
                .await
                .unwrap(),
            42
        );
    }
    for span in fixture.get_spans().await {
        assert_eq!(span.parent_context, None);
    }
}

async fn propagates_across_fresh_adapters(
    fixture: Arc<dyn TelemetryAdapterFixture>,
    factory: TelemetryAdapterFixtureFactory,
) {
    let Some(propagation) = fixture.propagation() else {
        return;
    };
    let receiver = factory().await;
    let worker = factory().await;
    let (Some(receiver_propagation), Some(worker_propagation)) =
        (receiver.propagation(), worker.propagation())
    else {
        panic!("Expected propagation on each fixture");
    };
    let propagation = &propagation;
    let sender_carrier = fixture
        .context()
        .start_span(SpanOptions::new("sender"), |span| async move {
            done(propagation.inject(&*span))
        })
        .await
        .unwrap();
    assert!(sender_carrier.is_some());
    let wire: TelemetryCarrier =
        serde_json::from_str(&pi_js::to_string(&sender_carrier).unwrap()).unwrap();
    let receiver_propagation_ref = &receiver_propagation;
    let receiver_carrier = receiver_propagation
        .extract(Some(&wire))
        .start_span(SpanOptions::new("receiver"), |span| async move {
            done(receiver_propagation_ref.inject(&*span))
        })
        .await
        .unwrap();
    assert!(receiver_carrier.is_some());
    let wire: TelemetryCarrier =
        serde_json::from_str(&pi_js::to_string(&receiver_carrier).unwrap()).unwrap();
    worker_propagation
        .extract(Some(&wire))
        .start_span(SpanOptions::new("worker"), |_| async { done(()) })
        .await
        .unwrap();
    assert_eq!(
        find_span(&receiver.get_spans().await, "receiver").parent_context,
        sender_carrier
    );
    assert_eq!(
        find_span(&worker.get_spans().await, "worker").parent_context,
        receiver_carrier
    );
    worker.async_dispose().await;
    receiver.async_dispose().await;
}

async fn admits_once_synchronously(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let admitted = AtomicBool::new(false);
    let calls = AtomicUsize::new(0);
    let expected = Arc::new(json!({ "value": 42 }));
    let context = fixture.context();
    let (admitted_ref, calls_ref, expected_ref) = (&admitted, &calls, &expected);
    let mut result = pin!(context.start_span(SpanOptions::new("success"), |_| {
        admitted_ref.store(true, Ordering::SeqCst);
        calls_ref.fetch_add(1, Ordering::SeqCst);
        let expected = expected_ref.clone();
        async move { done(expected) }
    }));
    let first = futures::poll!(result.as_mut());

    assert!(admitted.load(Ordering::SeqCst));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let value = match first {
        Poll::Ready(value) => value,
        Poll::Pending => result.await,
    };
    assert!(Arc::ptr_eq(&value.unwrap(), &expected));
    assert_eq!(
        find_span(&fixture.get_spans().await, "success").status,
        SpanStatus::Ok
    );
    assert!(find_span(&fixture.get_spans().await, "success").settled);
}

async fn preserves_rejection_values(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let context = fixture.context();
    let sync_error = error("sync");
    let thrown = sync_error.clone();
    rejects_with_same_value(
        context.start_span(SpanOptions::new("sync-error"), |_| {
            futures::future::ready(Err::<(), _>(thrown))
        }),
        &sync_error,
    )
    .await;

    let async_error = Arc::new(Rejection::Value(json!({ "kind": "async" })));
    let thrown = async_error.clone();
    rejects_with_same_value(
        context.start_span(SpanOptions::new("async-error"), |_| async move {
            Err::<(), _>(thrown)
        }),
        &async_error,
    )
    .await;

    let undefined = Arc::new(Rejection::Undefined);
    let thrown = undefined.clone();
    rejects_with_same_value(
        context.start_span(SpanOptions::new("undefined-error"), |_| {
            futures::future::ready(Err::<(), _>(thrown))
        }),
        &undefined,
    )
    .await;

    let spans = fixture.get_spans().await;
    for name in ["sync-error", "async-error", "undefined-error"] {
        assert!(matches!(
            find_span(&spans, name).status,
            SpanStatus::Error { .. }
        ));
    }
}

fn expected_error(message: &str) -> SpanStatus {
    SpanStatus::Error {
        error: Some(SpanError {
            name: "Expected".to_owned(),
            message: message.to_owned(),
        }),
    }
}

async fn uses_last_explicit_status(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let context = fixture.context();
    context
        .start_span(SpanOptions::new("last-status"), |span| async move {
            span.set_status(&expected_error("first"));
            span.set_status(&SpanStatus::Ok);
            done(())
        })
        .await
        .unwrap();

    let thrown = error("after explicit status");
    let throw = thrown.clone();
    rejects_with_same_value(
        context.start_span(SpanOptions::new("explicit-before-throw"), |span| {
            span.set_status(&SpanStatus::Ok);
            futures::future::ready(Err::<(), _>(throw))
        }),
        &thrown,
    )
    .await;

    let rejected = error("after async explicit status");
    let reject = rejected.clone();
    rejects_with_same_value(
        context.start_span(SpanOptions::new("explicit-before-rejection"), |span| {
            span.set_status(&expected_error("async failure"));
            futures::future::ready(Err::<(), _>(reject))
        }),
        &rejected,
    )
    .await;

    context
        .start_span(SpanOptions::new("expected-failure"), |span| async move {
            span.set_status(&expected_error("returned failure"));
            done(json!({ "ok": false }))
        })
        .await
        .unwrap();

    let spans = fixture.get_spans().await;
    assert_eq!(find_span(&spans, "last-status").status, SpanStatus::Ok);
    assert_eq!(
        find_span(&spans, "explicit-before-throw").status,
        SpanStatus::Ok
    );
    assert_eq!(
        find_span(&spans, "explicit-before-rejection").status,
        expected_error("async failure")
    );
    assert_eq!(
        find_span(&spans, "expected-failure").status,
        expected_error("returned failure")
    );
}

async fn merges_attributes_and_records_events(fixture: Arc<dyn TelemetryAdapterFixture>) {
    // Upstream also passes `ignored: undefined` and `count: undefined`, which adapters drop.
    let options = SpanOptions {
        attributes: Some(attributes([
            ("start", "value".into()),
            ("overwrite", "start".into()),
        ])),
        ..SpanOptions::new("recording")
    };
    fixture
        .context()
        .start_span(options, |span| async move {
            span.set_attributes(&attributes([
                ("count", 1.into()),
                ("overwrite", "middle".into()),
            ]));
            span.set_attributes(&attributes([("overwrite", "end".into())]));
            span.add_event("first", Some(&attributes([("index", 1.into())])))
                .unwrap();
            span.add_event("second", Some(&attributes([("index", 2.into())])))
                .unwrap();
            done(())
        })
        .await
        .unwrap();

    let span = find_span(&fixture.get_spans().await, "recording");
    assert_eq!(
        span.attributes,
        attributes([
            ("start", "value".into()),
            ("overwrite", "end".into()),
            ("count", 1.into()),
        ])
    );
    assert_eq!(
        serde_json::to_value(&span.events).unwrap(),
        json!([
            { "name": "first", "attributes": { "index": 1.0 } },
            { "name": "second", "attributes": { "index": 2.0 } },
        ]),
    );
}

async fn makes_calls_after_settlement_inert(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let options = SpanOptions {
        attributes: Some(attributes([("value", "initial".into())])),
        ..SpanOptions::new("settled")
    };
    let captured_span: Arc<dyn TelemetrySpan> = fixture
        .context()
        .start_span(options, |span| async move { done(span) })
        .await
        .unwrap();

    captured_span.set_attributes(&attributes([("value", "late".into())]));
    captured_span
        .add_event("late", Some(&attributes([("value", true.into())])))
        .unwrap();
    captured_span.set_status(&SpanStatus::Error { error: None });
    let child_admitted = AtomicBool::new(false);
    let child_admitted_ref = &child_admitted;
    let mut child_result = pin!(
        captured_span.start_span(SpanOptions::new("late-child"), |_| {
            child_admitted_ref.store(true, Ordering::SeqCst);
            async { done(7) }
        })
    );
    let first = futures::poll!(child_result.as_mut());
    assert!(child_admitted.load(Ordering::SeqCst));
    let value = match first {
        Poll::Ready(value) => value,
        Poll::Pending => child_result.await,
    };
    assert_eq!(value.unwrap(), 7);

    let spans = fixture.get_spans().await;
    assert_eq!(spans.len(), 1);
    assert_eq!(
        spans[0].attributes,
        attributes([("value", "initial".into())])
    );
    assert_eq!(spans[0].events, []);
    assert_eq!(spans[0].status, SpanStatus::Ok);
}

async fn records_nested_and_concurrent_children(fixture: Arc<dyn TelemetryAdapterFixture>) {
    let (release_first, first_gate) = oneshot::channel::<()>();

    fixture
        .context()
        .start_span(SpanOptions::new("parent"), |parent| async move {
            let mut first = pin!(parent.start_span(
                SpanOptions::new("first-child"),
                |_| async move {
                    let _ = first_gate.await;
                    done(())
                }
            ));
            // A JavaScript promise starts at once: run the first child up to its wait.
            let _ = futures::poll!(first.as_mut());
            let second = parent
                .start_span(SpanOptions::new("second-child"), |_| async { done("done") })
                .await
                .unwrap();
            assert_eq!(second, "done");
            let _ = release_first.send(());
            first.await.unwrap();
            done(())
        })
        .await
        .unwrap();

    let spans = fixture.get_spans().await;
    let parent = find_span(&spans, "parent");
    let first = find_span(&spans, "first-child");
    let second = find_span(&spans, "second-child");
    assert_eq!(parent.parent_id, None);
    assert_eq!(first.parent_id, Some(parent.id));
    assert_eq!(second.parent_id, Some(parent.id));
    let (Some(second_end), Some(first_end), Some(parent_end)) =
        (second.end_sequence, first.end_sequence, parent.end_sequence)
    else {
        panic!("Expected end sequences");
    };
    assert!(second_end < first_end);
    assert!(first_end < parent_end);
}
