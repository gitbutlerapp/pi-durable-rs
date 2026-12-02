//! Port of packages/ai/src/telemetry.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `AI_TELEMETRY_SCHEMA` is built from the same JSON that upstream's `as const` object is.
//! - The instrument cache is keyed by the metrics object's `Arc` address with a `Weak`, as upstream's `WeakMap` is
//!   keyed by object identity and drops entries with their adapters.
//! - `observeModelRequest`'s `options` is [`ObservedRequestOptions`]: the request's telemetry span and its
//!   `reasoning` option as JSON, which telemetry records only when it is a string.
//! - Upstream's adapters run a span callback synchronously, so the span exists when `observeModelRequest` returns. A
//!   Rust span future runs when polled: it is polled once on the spot, which starts the span in every adapter of
//!   pi-telemetry, and then spawned on tokio until the request's result ends it. An adapter that has not started
//!   the span by then records nothing of the request. Dropping the observer without a result also ends the span.
//! - The monotonic clock is `tokio::time::Instant`, so tests with a paused clock control durations.
//! - An adapter's throw is the `Err` of `add_event`, `record` and `add`, which the observer returns as its own throw
//!   (`LazyStreamObserver`, utils/event_stream.rs). A throw in `onResult` skips `finish()` as upstream's does, so the
//!   span never ends: the observer drops the span's task, where upstream leaves the span's promise pending.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, LazyLock, OnceLock, Weak};
use std::task::Context;

use futures::future::{AbortHandle, BoxFuture};
use parking_lot::Mutex;
use pi_js::AbortReason;
use pi_telemetry::metrics::TelemetryMetrics;
use pi_telemetry::{
    AttributeValue, NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, SchemaTelemetrySpan,
    SpanAttributes, SpanError, SpanStatus, TelemetryContext, TelemetryCounter, TelemetryHistogram,
    TelemetrySchemaDefinition, TelemetrySpan, create_typed_metrics, create_typed_span_starter,
    define_telemetry_schema,
};
use serde_json::json;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::types::{AssistantMessage, AssistantMessageEvent, JsonValue, Model, StopReason};
use crate::utils::event_stream::LazyStreamObserver;
use crate::utils::text::owned_slice;

fn schema_json() -> JsonValue {
    let provider =
        json!({ "type": "string", "description": "Provider identifier.", "required": true });
    let model =
        json!({ "type": "string", "description": "Requested model identifier.", "required": true });
    let stop = json!({
        "type": "string",
        "description": "Normalized stop reason.",
        "values": ["pending", "stop", "length", "toolUse", "error", "aborted", "deferred"],
    });
    let request = json!({
        "description": "One logical model request, including authentication and provider setup.",
        "parents": { "kind": "any" },
        "startAttributes": {
            "provider": provider,
            "api": { "type": "string", "description": "API identifier.", "required": true },
            "model": model,
            "reasoning": { "type": "string", "description": "Scalar requested reasoning level.", "required": false },
        },
        "endAttributes": {
            "stop": stop,
            "usage.input": { "type": "number", "description": "Uncached input tokens." },
            "usage.output": { "type": "number", "description": "Output tokens." },
            "usage.cache_read": { "type": "number", "description": "Cache-read tokens." },
            "usage.cache_write": { "type": "number", "description": "Cache-write tokens." },
            "cost.total": { "type": "number", "description": "Total request cost in USD." },
            "response.id": { "type": "string", "description": "Provider response identifier.", "cardinality": "high" },
        },
        "events": {
            "pi.ai.first_chunk": { "description": "First normalized stream event delivered.", "attributes": {} },
            "pi.ai.block": {
                "description": "A completed content block; content is never recorded.",
                "attributes": {
                    "type": {
                        "type": "string",
                        "description": "Block kind.",
                        "values": ["text", "thinking", "tool_call"],
                        "required": true,
                    },
                    "index": { "type": "number", "description": "Content block index.", "required": true },
                    "chars": { "type": "number", "description": "UTF-16 character count.", "required": true },
                    "tool": { "type": "string", "description": "Tool name, for tool-call blocks only.", "required": false },
                },
            },
        },
        "status": {
            "default": "ok",
            "errorWhen": "Stop reason is error: provider_error with at most 500 error-message characters. Aborted stays ok.",
        },
    });
    let mut poll = request.clone();
    poll["description"] = json!("One deferred-response poll, not the deferred request's lifetime.");
    let mut required_stop = stop.clone();
    required_stop["required"] = json!(true);
    json!({
        "version": 1,
        "spans": {
            "pi.ai.request": request,
            "pi.ai.poll": poll,
        },
        "metrics": {
            "pi.ai.request.duration": {
                "kind": "histogram",
                "description": "Logical request or poll duration.",
                "unit": "ms",
                "attributes": { "provider": provider, "model": model, "stop": required_stop },
            },
            "pi.ai.first_chunk.duration": {
                "kind": "histogram",
                "description": "Time to the first normalized stream event.",
                "unit": "ms",
                "attributes": { "provider": provider, "model": model },
            },
            "pi.ai.tokens": {
                "kind": "counter",
                "description": "Reported model token usage; pending and deferred polls are excluded.",
                "unit": "token",
                "attributes": {
                    "provider": provider,
                    "model": model,
                    "kind": {
                        "type": "string",
                        "description": "Token usage category.",
                        "values": ["input", "output", "cache_read", "cache_write"],
                        "required": true,
                    },
                },
            },
            "pi.ai.cost": {
                "kind": "counter",
                "description": "Reported model cost; pending and deferred polls are excluded.",
                "unit": "USD",
                "attributes": { "provider": provider, "model": model },
            },
        },
    })
}

/// Pi-owned request metadata, bounded error status, events, and low-cardinality metrics.
pub static AI_TELEMETRY_SCHEMA: LazyLock<TelemetrySchemaDefinition> = LazyLock::new(|| {
    define_telemetry_schema(
        serde_json::from_value(schema_json())
            .expect("the AI telemetry schema is a telemetry schema"),
    )
});

type RequestSpan = SchemaTelemetrySpan;

struct Instruments {
    request_duration: Arc<dyn TelemetryHistogram>,
    first_chunk_duration: Arc<dyn TelemetryHistogram>,
    tokens: Arc<dyn TelemetryCounter>,
    cost: Arc<dyn TelemetryCounter>,
}

fn create_instruments(adapter: Arc<dyn TelemetryMetrics>) -> Instruments {
    let metrics = create_typed_metrics(adapter, &[&AI_TELEMETRY_SCHEMA]);
    Instruments {
        request_duration: metrics.histogram("pi.ai.request.duration"),
        first_chunk_duration: metrics.histogram("pi.ai.first_chunk.duration"),
        tokens: metrics.counter("pi.ai.tokens"),
        cost: metrics.counter("pi.ai.cost"),
    }
}

type InstrumentCache = Vec<(Weak<dyn TelemetryMetrics>, Arc<Instruments>)>;

static INSTRUMENT_CACHE: LazyLock<Mutex<InstrumentCache>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

fn instruments_for(adapter: Arc<dyn TelemetryMetrics>) -> Arc<Instruments> {
    let address = Arc::as_ptr(&adapter).cast::<()>();
    let mut cache = INSTRUMENT_CACHE.lock();
    cache.retain(|(metrics, _)| metrics.strong_count() > 0);
    if let Some((_, instruments)) = cache
        .iter()
        .find(|(metrics, _)| metrics.as_ptr().cast::<()>() == address)
    {
        return instruments.clone();
    }
    let instruments = Arc::new(create_instruments(adapter.clone()));
    cache.push((Arc::downgrade(&adapter), instruments.clone()));
    instruments
}

/// The options `observeModelRequest` reads: `{ telemetry?: TelemetrySpan; reasoning?: unknown }`.
#[derive(Clone, Default)]
pub struct ObservedRequestOptions {
    pub telemetry: Option<Arc<dyn TelemetrySpan>>,
    /// The request's `reasoning` option, recorded only when it is a string.
    pub reasoning: Option<JsonValue>,
}

/// `StopReason` as its JSON string.
fn stop_reason_name(reason: StopReason) -> &'static str {
    match reason {
        StopReason::Pending => "pending",
        StopReason::Stop => "stop",
        StopReason::Length => "length",
        StopReason::ToolUse => "toolUse",
        StopReason::Error => "error",
        StopReason::Aborted => "aborted",
        StopReason::Deferred => "deferred",
    }
}

fn with_attribute(
    attributes: &SpanAttributes,
    name: &str,
    value: impl Into<AttributeValue>,
) -> SpanAttributes {
    let mut attributes = attributes.clone();
    attributes.insert(name.to_owned(), value.into());
    attributes
}

/// Milliseconds since `started` on the monotonic clock, as `performance.now() - started`.
fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_nanos() as f64 / 1e6
}

struct ModelRequestObserver {
    started: Instant,
    attributes: SpanAttributes,
    instruments: Arc<Instruments>,
    span: Arc<OnceLock<Arc<RequestSpan>>>,
    finish: Option<oneshot::Sender<()>>,
    /// Drops the span's task, which leaves the span open.
    span_task: AbortHandle,
    first: bool,
    tool_chars: HashMap<usize, usize>,
    poll: bool,
}

impl ModelRequestObserver {
    fn span(&self) -> Arc<RequestSpan> {
        self.span
            .get()
            .cloned()
            .unwrap_or_else(|| NOOP_TELEMETRY_CONTEXT.clone())
    }
}

impl LazyStreamObserver for ModelRequestObserver {
    fn on_event(&mut self, event: &AssistantMessageEvent) -> Result<(), AbortReason> {
        let span = self.span();
        if self.first {
            self.first = false;
            span.add_event("pi.ai.first_chunk", None)?;
            self.instruments.first_chunk_duration.record(
                elapsed_ms(self.started),
                Some(&self.attributes),
                Some(span.as_ref()),
            )?;
        }
        match event {
            AssistantMessageEvent::ToolcallDelta {
                content_index,
                delta,
                ..
            } => {
                *self.tool_chars.entry(*content_index).or_insert(0) += pi_js::utf16_len(delta);
            }
            AssistantMessageEvent::TextEnd {
                content_index,
                content,
                ..
            }
            | AssistantMessageEvent::ThinkingEnd {
                content_index,
                content,
                ..
            } => {
                let block_type = if matches!(event, AssistantMessageEvent::TextEnd { .. }) {
                    "text"
                } else {
                    "thinking"
                };
                span.add_event(
                    "pi.ai.block",
                    Some(&SpanAttributes::from([
                        ("type".to_owned(), AttributeValue::from(block_type)),
                        (
                            "index".to_owned(),
                            AttributeValue::from(*content_index as f64),
                        ),
                        (
                            "chars".to_owned(),
                            AttributeValue::from(pi_js::utf16_len(content) as f64),
                        ),
                    ])),
                )?;
            }
            AssistantMessageEvent::ToolcallEnd {
                content_index,
                tool_call,
                ..
            } => {
                let chars = self.tool_chars.remove(content_index).unwrap_or(0);
                span.add_event(
                    "pi.ai.block",
                    Some(&SpanAttributes::from([
                        ("type".to_owned(), AttributeValue::from("tool_call")),
                        (
                            "index".to_owned(),
                            AttributeValue::from(*content_index as f64),
                        ),
                        ("chars".to_owned(), AttributeValue::from(chars as f64)),
                        (
                            "tool".to_owned(),
                            AttributeValue::from(tool_call.name.as_str()),
                        ),
                    ])),
                )?;
            }
            _ => {}
        }
        Ok(())
    }

    fn on_result(&mut self, message: Option<&AssistantMessage>) -> Result<(), AbortReason> {
        if let Some(message) = message
            && let Err(thrown) = self.observe_message(message)
        {
            // Upstream's throw skips `finish()`, so its span never ends. Dropping the span's task leaves it open the
            // same way: the adapter never sees the callback end.
            self.span_task.abort();
            return Err(thrown);
        }
        if let Some(finish) = self.finish.take() {
            let _ = finish.send(());
        }
        Ok(())
    }
}

impl ModelRequestObserver {
    /// `onResult`'s telemetry of a message, up to the adapter's first throw.
    fn observe_message(&mut self, message: &AssistantMessage) -> Result<(), AbortReason> {
        let span = self.span();
        let stop = stop_reason_name(message.stop_reason);
        let mut end_attributes = SpanAttributes::from([
            ("stop".to_owned(), AttributeValue::from(stop)),
            (
                "usage.input".to_owned(),
                AttributeValue::from(message.usage.input),
            ),
            (
                "usage.output".to_owned(),
                AttributeValue::from(message.usage.output),
            ),
            (
                "usage.cache_read".to_owned(),
                AttributeValue::from(message.usage.cache_read),
            ),
            (
                "usage.cache_write".to_owned(),
                AttributeValue::from(message.usage.cache_write),
            ),
            (
                "cost.total".to_owned(),
                AttributeValue::from(message.usage.cost.total),
            ),
        ]);
        if let Some(response_id) = &message.response_id {
            end_attributes.insert(
                "response.id".to_owned(),
                AttributeValue::from(response_id.as_str()),
            );
        }
        span.set_attributes(&end_attributes);
        if message.stop_reason == StopReason::Error {
            span.set_status(&SpanStatus::Error {
                error: Some(SpanError {
                    name: "provider_error".to_owned(),
                    message: owned_slice(
                        message.error_message.as_deref().unwrap_or(""),
                        0,
                        Some(500),
                    ),
                }),
            });
        }
        self.instruments.request_duration.record(
            elapsed_ms(self.started),
            Some(&with_attribute(&self.attributes, "stop", stop)),
            Some(span.as_ref()),
        )?;
        if !self.poll
            || !matches!(
                message.stop_reason,
                StopReason::Pending | StopReason::Deferred
            )
        {
            let tokens = &self.instruments.tokens;
            tokens.add(
                message.usage.input,
                Some(&with_attribute(&self.attributes, "kind", "input")),
            )?;
            tokens.add(
                message.usage.output,
                Some(&with_attribute(&self.attributes, "kind", "output")),
            )?;
            tokens.add(
                message.usage.cache_read,
                Some(&with_attribute(&self.attributes, "kind", "cache_read")),
            )?;
            tokens.add(
                message.usage.cache_write,
                Some(&with_attribute(&self.attributes, "kind", "cache_write")),
            )?;
            self.instruments
                .cost
                .add(message.usage.cost.total, Some(&self.attributes))?;
        }
        Ok(())
    }
}

/// Polls `future` once now, then leaves the rest to a tokio task.
fn start_now(mut future: BoxFuture<'static, ()>) {
    let waker = futures::task::noop_waker();
    if future
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending()
    {
        tokio::spawn(future);
    }
}

pub fn observe_model_request(
    requested_model: &Model,
    options: Option<&ObservedRequestOptions>,
    poll: bool,
) -> Box<dyn LazyStreamObserver> {
    let started = Instant::now();
    let attributes = SpanAttributes::from([
        (
            "provider".to_owned(),
            AttributeValue::from(requested_model.provider.as_str()),
        ),
        (
            "model".to_owned(),
            AttributeValue::from(requested_model.id.as_str()),
        ),
    ]);
    let telemetry = options.and_then(|options| options.telemetry.clone());
    let adapter = telemetry
        .as_ref()
        .and_then(|telemetry| telemetry.metrics())
        .unwrap_or_else(|| NOOP_TELEMETRY_METRICS.clone());
    let instruments = instruments_for(adapter);
    let span = Arc::new(OnceLock::new());
    let (finish, finished) = oneshot::channel::<()>();

    let mut start_attributes = attributes.clone();
    start_attributes.insert(
        "api".to_owned(),
        AttributeValue::from(requested_model.api.as_str()),
    );
    if let Some(JsonValue::String(reasoning)) =
        options.and_then(|options| options.reasoning.as_ref())
    {
        start_attributes.insert(
            "reasoning".to_owned(),
            AttributeValue::from(reasoning.as_str()),
        );
    }
    let parent: Arc<dyn TelemetryContext> = match telemetry {
        Some(telemetry) => telemetry,
        None => NOOP_TELEMETRY_CONTEXT.clone(),
    };
    let start = create_typed_span_starter(parent, &[&AI_TELEMETRY_SCHEMA]);
    let name = if poll { "pi.ai.poll" } else { "pi.ai.request" };
    let run_span = span.clone();
    let (span_future, span_task) = futures::future::abortable(async move {
        let run = move |active_span: Arc<RequestSpan>, _child| async move {
            let _ = run_span.set(active_span);
            // The observer's result, or the observer going away, ends the span.
            let _ = finished.await;
            Ok::<(), Infallible>(())
        };
        let _ = start.start_span(name, start_attributes, run).await;
    });
    start_now(Box::pin(async move {
        let _ = span_future.await;
    }));

    Box::new(ModelRequestObserver {
        started,
        attributes,
        instruments,
        span,
        finish: Some(finish),
        span_task,
        first: true,
        tool_chars: HashMap::new(),
        poll,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_the_schema() {
        let request = &AI_TELEMETRY_SCHEMA.spans["pi.ai.request"];
        assert!(request.start_attributes["provider"].required);
        assert_eq!(
            AI_TELEMETRY_SCHEMA.spans["pi.ai.poll"].description,
            "One deferred-response poll, not the deferred request's lifetime."
        );
        assert_eq!(stop_reason_name(StopReason::ToolUse), "toolUse");
    }
}
