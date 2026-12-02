//! Port of packages/telemetry/test/telemetry.test.ts at upstream 0b251093e.
//!
//! The `expectTypeOf` and `@ts-expect-error` checks are TypeScript compile-time checks with no Rust counterpart (the
//! crate header of pi-telemetry says why); the runtime assertions of each case are ported.

use std::convert::Infallible;
use std::sync::Arc;

use pi_telemetry::{
    AsSpanError, SpanError, TelemetrySchemaDefinition, TelemetrySpan, define_telemetry_schema,
};
use serde_json::json;

/// A thrown value that is not an `Error`, like upstream's `{ kind: "sync" }`.
#[derive(Debug, PartialEq)]
pub struct ThrownObject {
    pub kind: &'static str,
}

impl AsSpanError for ThrownObject {
    fn as_span_error(&self) -> Option<SpanError> {
        None
    }
}

fn schema(value: serde_json::Value) -> TelemetrySchemaDefinition {
    define_telemetry_schema(serde_json::from_value(value).expect("a telemetry schema"))
}

fn attributes<const N: usize>(
    entries: [(&str, pi_telemetry::AttributeValue); N],
) -> pi_telemetry::SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

mod telemetry_schemas {
    use super::*;
    use pi_telemetry::{InMemoryTelemetryContext, create_typed_span_starter};

    #[test]
    fn preserves_serializable_definitions_and_infers_exact_attributes() {
        let definition = json!({
            "version": 1,
            "spans": {
                "operation": {
                    "description": "Test operation",
                    "parents": { "kind": "any" },
                    "startAttributes": {
                        "kind": { "type": "string", "required": true, "values": ["read", "write"], "description": "Kind" },
                    },
                    "endAttributes": {},
                    "events": {
                        "result": {
                            "description": "Result",
                            "attributes": {
                                "outcome": { "type": "string", "required": true, "values": ["ok", "error"], "description": "Outcome" },
                            },
                        },
                    },
                    "status": { "default": "ok", "errorWhen": "The operation fails" },
                },
            },
        });
        let parsed: TelemetrySchemaDefinition = serde_json::from_value(definition.clone()).unwrap();
        let schema = define_telemetry_schema(parsed.clone());
        assert_eq!(schema, parsed);
        let text = pi_js::to_string(&schema).expect("JSON.stringify(schema) does not throw");
        let reparsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reparsed, definition);
    }

    #[tokio::test]
    async fn combines_schema_vocabularies_and_binds_child_starters_to_their_parent_spans() {
        let operation_schema = schema(json!({
            "version": 1,
            "spans": {
                "operation": {
                    "description": "Operation",
                    "parents": { "kind": "root_or_external" },
                    "startAttributes": {
                        "kind": { "type": "string", "required": true, "values": ["read", "write"], "description": "Kind" },
                    },
                    "endAttributes": {},
                    "status": { "default": "ok", "errorWhen": "The operation fails" },
                },
            },
        }));
        let request_schema = schema(json!({
            "version": 3,
            "spans": {
                "request": {
                    "description": "Request",
                    "parents": { "kind": "spans", "spans": ["operation"] },
                    "startAttributes": {
                        "provider": { "type": "string", "required": true, "description": "Provider" },
                    },
                    "endAttributes": {
                        "response": { "type": "string", "description": "Response kind" },
                    },
                    "status": { "default": "ok", "errorWhen": "The request fails" },
                },
            },
        }));
        let telemetry_context = InMemoryTelemetryContext::new();
        let start_span = create_typed_span_starter(
            telemetry_context.clone(),
            &[&operation_schema, &request_schema],
        );

        let result = start_span
            .start_span(
                "operation",
                attributes([("kind", "read".into())]),
                |_operation_span, start_child_span| async move {
                    start_child_span
                        .start_span(
                            "request",
                            attributes([("provider", "example".into())]),
                            |request_span, _| async move {
                                request_span
                                    .set_attributes(&attributes([("response", "cached".into())]));
                                Ok::<_, Infallible>(42)
                            },
                        )
                        .await
                },
            )
            .await;

        assert_eq!(result, Ok(42));
        let spans = telemetry_context.get_spans();
        let operation_span = spans.iter().find(|span| span.name == "operation").unwrap();
        let request_span = spans.iter().find(|span| span.name == "request").unwrap();
        assert_eq!(operation_span.parent_id, None);
        assert_eq!(request_span.parent_id, Some(operation_span.id));

        let sync_error = Arc::new(ThrownObject { kind: "sync" });
        let thrown = sync_error.clone();
        let sync_result = start_span
            .start_span(
                "operation",
                attributes([("kind", "write".into())]),
                |_, _| async move { Err::<(), _>(thrown) },
            )
            .await;
        assert!(Arc::ptr_eq(&sync_result.unwrap_err(), &sync_error));

        let async_error = Arc::new(ThrownObject { kind: "async" });
        let thrown = async_error.clone();
        let async_result = start_span
            .start_span(
                "request",
                attributes([("provider", "example".into())]),
                |_, _| async move {
                    tokio::task::yield_now().await;
                    Err::<(), _>(thrown)
                },
            )
            .await;
        assert!(Arc::ptr_eq(&async_result.unwrap_err(), &async_error));
    }
}

mod noop_telemetry_context {
    use super::*;
    use futures::FutureExt;
    use parking_lot::Mutex;
    use pi_telemetry::{
        NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, NOOP_TELEMETRY_PROPAGATION, SpanLink,
        SpanOptions, SpanStatus, TelemetryContextExt,
    };

    #[tokio::test]
    async fn admits_callbacks_synchronously_and_reuses_one_inert_span() {
        let admitted = Mutex::new(false);
        let first_span: Mutex<Option<Arc<dyn TelemetrySpan>>> = Mutex::new(None);
        let (admitted_ref, first_span_ref) = (&admitted, &first_span);
        // A callback that does not wait finishes on the first poll: the no-op span adds no wait of its own.
        let result = NOOP_TELEMETRY_CONTEXT
            .start_span(SpanOptions::new("first"), |span| async move {
                *admitted_ref.lock() = true;
                *first_span_ref.lock() = Some(span.clone());
                let child = span
                    .start_span(SpanOptions::new("child"), |child_span| async move {
                        Ok::<_, Infallible>(child_span)
                    })
                    .await
                    .unwrap();
                assert!(Arc::ptr_eq(&child, &span));
                Ok::<_, Infallible>(42)
            })
            .now_or_never();

        assert!(*admitted.lock());
        assert_eq!(result, Some(Ok(42)));
        // `Object.isFrozen(firstSpan)`: the shared span has no state to change.
        let first_span = first_span.lock().clone().unwrap();
        assert!(Arc::ptr_eq(
            &NOOP_TELEMETRY_CONTEXT.metrics().unwrap(),
            &NOOP_TELEMETRY_METRICS
        ));
        assert!(Arc::ptr_eq(
            &NOOP_TELEMETRY_CONTEXT.propagation().unwrap(),
            &NOOP_TELEMETRY_PROPAGATION
        ));
        assert!(Arc::ptr_eq(
            &first_span.metrics().unwrap(),
            &NOOP_TELEMETRY_METRICS
        ));
        assert!(Arc::ptr_eq(
            &first_span.propagation().unwrap(),
            &NOOP_TELEMETRY_PROPAGATION
        ));
    }

    #[tokio::test]
    async fn preserves_synchronous_and_asynchronous_rejection_values() {
        let sync_error = Arc::new(ThrownObject { kind: "sync" });
        let thrown = sync_error.clone();
        let sync = NOOP_TELEMETRY_CONTEXT
            .start_span(
                SpanOptions::new("sync"),
                |_| async move { Err::<(), _>(thrown) },
            )
            .await;
        assert!(Arc::ptr_eq(&sync.unwrap_err(), &sync_error));

        let async_error = Arc::new(ThrownObject { kind: "async" });
        let thrown = async_error.clone();
        let async_result = NOOP_TELEMETRY_CONTEXT
            .start_span(SpanOptions::new("async"), |_| async move {
                tokio::task::yield_now().await;
                Err::<(), _>(thrown)
            })
            .await;
        assert!(Arc::ptr_eq(&async_result.unwrap_err(), &async_error));
    }

    #[tokio::test]
    async fn ignores_typed_recording_payloads() {
        let options = SpanOptions {
            attributes: Some(attributes([("kind", "test".into())])),
            ..SpanOptions::new("operation")
        };
        let result = NOOP_TELEMETRY_CONTEXT
            .start_span(options, |span| async move {
                span.add_event("event", Some(&attributes([("count", 1.into())])))
                    .unwrap();
                span.set_attributes(&attributes([("complete", true.into())]));
                span.set_status(&SpanStatus::Error {
                    error: Some(SpanError {
                        name: "Expected".to_owned(),
                        message: "test".to_owned(),
                    }),
                });
                span.add_link(&SpanLink::new(span.clone()));
                Ok::<_, Infallible>(42)
            })
            .await;
        assert_eq!(result, Ok(42));
    }
}
