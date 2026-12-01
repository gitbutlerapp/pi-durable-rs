//! Port of packages/ai/test/telemetry.test.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Upstream sends the requests through `createModels()` and `createProvider()` (models.ts, task ai-models-src,
//!   which depends on this task). Until it lands, [`stand_in`] is a minimal Models runtime that dispatches as
//!   `ModelsImpl.stream`/`streamSimple`/`streamDeferred` and `createProvider` do: `lazyStream` with
//!   `observeModelRequest`, without auth resolution. Task ai-api-shared switches these tests to `pi_ai::models`; each
//!   case that goes through the stand-in says so in a `// stand-in until ai-api-shared` comment.
//! - Events and messages are values: identity checks (`toBe`) compare values, and the stream's timing of the final
//!   message (`durationMs`, set in place upstream) is left out of the comparison.
//! - `vi.spyOn(performance, "now")` is a paused tokio clock; `vi.spyOn(telemetry, "histogram")` is a span whose
//!   metrics count instrument calls before passing them to the recorder.
//! - The heap measurement of #9265 is a check that the recorded span holds only the bounded message.

#![allow(
    clippy::field_reassign_with_default,
    reason = "options set `telemetry` on the base options they deref to, which struct update syntax cannot reach"
)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt};
use parking_lot::Mutex;
use pi_ai::telemetry::{AI_TELEMETRY_SCHEMA, ObservedRequestOptions, observe_model_request};
use pi_ai::types::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, DeferredFetchOptions,
    DeferredHandle, Model, ModelCost, ModelInputModality, ProviderStreamOptions,
    SimpleStreamOptions, StopReason, TextContent, ThinkingContent, ThinkingLevel, ToolCall, Usage,
    UsageCost,
};
use pi_ai::utils::event_stream::{
    AssistantMessageEventStream, LazySource, LazyStreamObserver, lazy_stream,
};
use pi_telemetry::metrics::{
    HistogramOptions, InstrumentOptions, MetricKind, TelemetryCounter, TelemetryHistogram,
    TelemetryMetrics, TelemetryUpDownCounter,
};
use pi_telemetry::{
    AttributeValue, InMemoryTelemetryContext, RecordedTelemetryEvent, SpanAttributes, SpanCallback,
    SpanError, SpanLink, SpanOptions, SpanStatus, TelemetryContext, TelemetryContextExt,
    TelemetryPropagation, TelemetrySpan,
};
use serde_json::{Value, json};

/// A minimal Models runtime for these tests, until task ai-models-src ports models.ts.
pub(crate) mod stand_in {
    use super::*;

    pub type StreamFn =
        Arc<dyn Fn(&Model, &ProviderStreamOptions) -> AssistantMessageEventStream + Send + Sync>;
    pub type StreamSimpleFn =
        Arc<dyn Fn(&Model, &SimpleStreamOptions) -> AssistantMessageEventStream + Send + Sync>;
    pub type FetchDeferredFn = Arc<
        dyn Fn(&Model, &DeferredHandle, &DeferredFetchOptions) -> AssistantMessageEventStream
            + Send
            + Sync,
    >;
    pub type CancelDeferredFn =
        Arc<dyn Fn(&Model, &DeferredHandle, &pi_ai::types::DeferredCancelOptions) + Send + Sync>;

    /// `ProviderStreams`.
    #[derive(Clone)]
    pub struct ProviderApi {
        pub stream: StreamFn,
        pub stream_simple: StreamSimpleFn,
        pub fetch_deferred: Option<FetchDeferredFn>,
        pub cancel_deferred: Option<CancelDeferredFn>,
    }

    /// `createProvider({ id, models, api })`.
    pub struct Provider {
        pub id: String,
        pub models: Vec<Model>,
        pub api: ProviderApi,
    }

    impl Provider {
        pub fn stream(
            &self,
            model: &Model,
            options: &ProviderStreamOptions,
        ) -> AssistantMessageEventStream {
            (self.api.stream)(model, options)
        }

        pub fn stream_simple(
            &self,
            model: &Model,
            options: &SimpleStreamOptions,
        ) -> AssistantMessageEventStream {
            (self.api.stream_simple)(model, options)
        }

        pub fn fetch_deferred(
            &self,
            model: &Model,
            handle: &DeferredHandle,
            options: &DeferredFetchOptions,
        ) -> AssistantMessageEventStream {
            let implementation = self.api.fetch_deferred.clone();
            let (setup_model, handle, setup_options) =
                (model.clone(), handle.clone(), options.clone());
            lazy_stream(
                model,
                async move {
                    let implementation =
                        implementation.ok_or("API does not support deferred responses")?;
                    Ok(implementation(&setup_model, &handle, &setup_options).into())
                },
                None,
                options.signal.clone(),
            )
        }

        pub fn cancel_deferred(
            &self,
            model: &Model,
            handle: &DeferredHandle,
            options: &pi_ai::types::DeferredCancelOptions,
        ) {
            if let Some(cancel) = &self.api.cancel_deferred {
                cancel(model, handle, options);
            }
        }
    }

    type SetupResult = Result<LazySource, Box<dyn std::error::Error + Send + Sync>>;

    /// `createModels()` with `setProvider()`.
    #[derive(Default)]
    pub struct Models {
        providers: Vec<Arc<Provider>>,
    }

    impl Models {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn set_provider(&mut self, provider: Provider) {
            self.providers.retain(|existing| existing.id != provider.id);
            self.providers.push(Arc::new(provider));
        }

        fn require_chat_provider(
            providers: &[Arc<Provider>],
            model: &Model,
        ) -> Result<Arc<Provider>, Box<dyn std::error::Error + Send + Sync>> {
            providers
                .iter()
                .find(|provider| provider.id == model.provider)
                .cloned()
                .ok_or_else(|| format!("Unknown provider: {}", model.provider).into())
        }

        fn dispatch(
            &self,
            model: &Model,
            observed: ObservedRequestOptions,
            poll: bool,
            signal: Option<pi_js::AbortSignal>,
            run: impl FnOnce(&Provider, &Model) -> AssistantMessageEventStream + Send + 'static,
        ) -> AssistantMessageEventStream {
            let providers = self.providers.clone();
            let setup_model = model.clone();
            let setup = async move {
                let provider = Self::require_chat_provider(&providers, &setup_model)?;
                let result: SetupResult = Ok(run(&provider, &setup_model).into());
                result
            };
            lazy_stream(
                model,
                setup,
                Some(observe_model_request(model, Some(&observed), poll)),
                signal,
            )
        }

        pub fn stream(
            &self,
            model: &Model,
            options: ProviderStreamOptions,
        ) -> AssistantMessageEventStream {
            let observed = ObservedRequestOptions {
                telemetry: options.telemetry.clone(),
                reasoning: options.extra.get("reasoning").cloned(),
            };
            let signal = options.signal.clone();
            self.dispatch(model, observed, false, signal, move |provider, model| {
                provider.stream(model, &options)
            })
        }

        pub async fn complete(
            &self,
            model: &Model,
            options: ProviderStreamOptions,
        ) -> AssistantMessage {
            self.stream(model, options).result().await
        }

        pub fn stream_simple(
            &self,
            model: &Model,
            options: SimpleStreamOptions,
        ) -> AssistantMessageEventStream {
            let observed = ObservedRequestOptions {
                telemetry: options.telemetry.clone(),
                reasoning: options.reasoning.map(|reasoning| {
                    serde_json::to_value(reasoning).expect("a thinking level is JSON")
                }),
            };
            let signal = options.signal.clone();
            self.dispatch(model, observed, false, signal, move |provider, model| {
                provider.stream_simple(model, &options)
            })
        }

        pub async fn complete_simple(
            &self,
            model: &Model,
            options: SimpleStreamOptions,
        ) -> AssistantMessage {
            self.stream_simple(model, options).result().await
        }

        pub fn stream_deferred(
            &self,
            model: &Model,
            handle: &DeferredHandle,
            options: DeferredFetchOptions,
        ) -> AssistantMessageEventStream {
            let observed = ObservedRequestOptions {
                telemetry: options.telemetry.clone(),
                reasoning: None,
            };
            let signal = options.signal.clone();
            let handle = handle.clone();
            self.dispatch(model, observed, true, signal, move |provider, model| {
                provider.fetch_deferred(model, &handle, &options)
            })
        }

        pub async fn fetch_deferred(
            &self,
            model: &Model,
            handle: &DeferredHandle,
            options: DeferredFetchOptions,
        ) -> AssistantMessage {
            self.stream_deferred(model, handle, options).result().await
        }

        pub fn cancel_deferred(
            &self,
            model: &Model,
            handle: &DeferredHandle,
            options: &pi_ai::types::DeferredCancelOptions,
        ) {
            if let Ok(provider) = Self::require_chat_provider(&self.providers, model) {
                provider.cancel_deferred(model, handle, options);
            }
        }
    }
}

use stand_in::{Models, Provider, ProviderApi};

fn model() -> Model {
    Model {
        id: "model".to_owned(),
        name: "Model".to_owned(),
        api: "telemetry-test".to_owned(),
        provider: "test".to_owned(),
        base_url: "https://example.test".to_owned(),
        reasoning: true,
        input: vec![ModelInputModality::Text],
        cost: ModelCost {
            input: 1.0,
            output: 2.0,
            cache_read: 3.0,
            cache_write: 4.0,
            ..ModelCost::default()
        },
        context_window: 1000.0,
        max_tokens: 100.0,
        ..Model::default()
    }
}

fn handle() -> DeferredHandle {
    let model = model();
    DeferredHandle {
        provider: model.provider,
        model_id: model.id,
        api: model.api,
        id: "deferred-secret".to_owned(),
        ..DeferredHandle::default()
    }
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64
}

fn message(stop_reason: StopReason) -> AssistantMessage {
    let model = model();
    AssistantMessage {
        api: model.api,
        provider: model.provider,
        model: model.id,
        content: vec![
            AssistantContent::Text(TextContent::new("text-secret")),
            AssistantContent::Thinking(ThinkingContent::new("thinking-secret")),
            AssistantContent::ToolCall(ToolCall::new(
                "call-secret",
                "lookup",
                serde_json::Map::from_iter([("value".to_owned(), json!("argument-secret"))]),
            )),
        ],
        usage: Usage {
            input: 11.0,
            output: 22.0,
            cache_read: 33.0,
            cache_write: 44.0,
            total_tokens: 110.0,
            cost: UsageCost {
                input: 0.1,
                output: 0.2,
                cache_read: 0.3,
                cache_write: 0.4,
                total: 1.0,
                ..UsageCost::default()
            },
            ..Usage::default()
        },
        response_id: Some("response".to_owned()),
        stop_reason,
        timestamp: now_ms(),
        ..AssistantMessage::default()
    }
}

fn events(result: &AssistantMessage) -> Vec<AssistantMessageEvent> {
    let AssistantContent::ToolCall(tool_call) = &result.content[2] else {
        panic!("Missing tool call");
    };
    let partial = result.clone();
    vec![
        AssistantMessageEvent::Start {
            partial: partial.clone(),
        },
        AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: "text-secret".to_owned(),
            partial: partial.clone(),
        },
        AssistantMessageEvent::TextEnd {
            content_index: 0,
            content: "text-secret".to_owned(),
            partial: partial.clone(),
        },
        AssistantMessageEvent::ThinkingEnd {
            content_index: 1,
            content: "thinking-secret".to_owned(),
            partial: partial.clone(),
        },
        AssistantMessageEvent::ToolcallDelta {
            content_index: 2,
            delta: "{\"value\":".to_owned(),
            partial: partial.clone(),
        },
        AssistantMessageEvent::ToolcallDelta {
            content_index: 2,
            delta: "\"argument-secret\"}".to_owned(),
            partial: partial.clone(),
        },
        AssistantMessageEvent::ToolcallEnd {
            content_index: 2,
            tool_call: tool_call.clone(),
            partial: partial.clone(),
        },
        if matches!(result.stop_reason, StopReason::Error | StopReason::Aborted) {
            AssistantMessageEvent::Error {
                reason: result.stop_reason,
                error: result.clone(),
            }
        } else {
            AssistantMessageEvent::Done {
                reason: if result.stop_reason == StopReason::Pending {
                    StopReason::Deferred
                } else {
                    result.stop_reason
                },
                message: result.clone(),
            }
        },
    ]
}

/// A message without the stream's timing, for comparisons with the message a test built.
fn untimed(message: &AssistantMessage) -> AssistantMessage {
    AssistantMessage {
        duration_ms: None,
        ..message.clone()
    }
}

fn untimed_event(event: &AssistantMessageEvent) -> AssistantMessageEvent {
    match event {
        AssistantMessageEvent::Done { reason, message } => AssistantMessageEvent::Done {
            reason: *reason,
            message: untimed(message),
        },
        AssistantMessageEvent::Error { reason, error } => AssistantMessageEvent::Error {
            reason: *reason,
            error: untimed(error),
        },
        other => other.clone(),
    }
}

fn setup(result: AssistantMessage) -> (Models, Vec<AssistantMessageEvent>) {
    let mut models = Models::new();
    let stream_events = events(&result);
    let respond = {
        let stream_events = stream_events.clone();
        move || {
            let stream = AssistantMessageEventStream::new();
            for event in &stream_events {
                stream.push(event.clone());
            }
            stream.end(Some(result.clone()));
            stream
        }
    };
    let (stream_respond, simple_respond, deferred_respond) =
        (respond.clone(), respond.clone(), respond);
    models.set_provider(Provider {
        id: model().provider,
        models: vec![model()],
        api: ProviderApi {
            stream: Arc::new(move |_, _| stream_respond()),
            stream_simple: Arc::new(move |_, _| simple_respond()),
            fetch_deferred: Some(Arc::new(move |_, _, _| deferred_respond())),
            cancel_deferred: None,
        },
    });
    (models, stream_events)
}

async fn settled(telemetry: &InMemoryTelemetryContext) {
    for _ in 0..10_000 {
        if telemetry.get_spans().iter().all(|span| span.settled) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the spans did not settle");
}

/// Span attributes from a JSON object of strings and numbers.
fn attributes(value: Value) -> SpanAttributes {
    let Value::Object(object) = value else {
        panic!("not an object")
    };
    object
        .into_iter()
        .map(|(name, value)| {
            let value = match value {
                Value::String(text) => AttributeValue::String(text),
                Value::Number(number) => AttributeValue::Number(number.as_f64().expect("a number")),
                Value::Bool(flag) => AttributeValue::Boolean(flag),
                other => panic!("not an attribute value: {other}"),
            };
            (name, value)
        })
        .collect()
}

fn recorded_event(name: &str, value: Value) -> RecordedTelemetryEvent {
    RecordedTelemetryEvent {
        name: name.to_owned(),
        attributes: attributes(value),
    }
}

fn simple_options(telemetry: &Arc<dyn TelemetrySpan>) -> SimpleStreamOptions {
    let mut options = SimpleStreamOptions::default();
    options.telemetry = Some(telemetry.clone());
    options
}

fn deferred_options(telemetry: &Arc<dyn TelemetrySpan>) -> DeferredFetchOptions {
    let mut options = DeferredFetchOptions::default();
    options.telemetry = Some(telemetry.clone());
    options
}

fn stream_options(telemetry: &Arc<dyn TelemetrySpan>) -> ProviderStreamOptions {
    let mut options = ProviderStreamOptions::default();
    options.telemetry = Some(telemetry.clone());
    options
}

/// A span that passes everything to `inner` but has its own metrics capability: upstream's `{ ...span, metrics }`.
struct WithMetrics {
    inner: Arc<dyn TelemetrySpan>,
    metrics: Option<Arc<dyn TelemetryMetrics>>,
}

impl TelemetryContext for WithMetrics {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        self.metrics.clone()
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        self.inner.propagation()
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        self.inner.start_span_dyn(options, callback)
    }
}

impl TelemetrySpan for WithMetrics {
    fn add_link(&self, link: &SpanLink) {
        self.inner.add_link(link);
    }

    fn add_event(&self, name: &str, attributes: Option<&SpanAttributes>) {
        self.inner.add_event(name, attributes);
    }

    fn set_attributes(&self, attributes: &SpanAttributes) {
        self.inner.set_attributes(attributes);
    }

    fn set_status(&self, status: &SpanStatus) {
        self.inner.set_status(status);
    }
}

/// Metrics that record the names of the instruments created, then create them in `inner`: `vi.spyOn`.
struct SpyMetrics {
    inner: Arc<dyn TelemetryMetrics>,
    histograms: Mutex<Vec<String>>,
    counters: Mutex<Vec<String>>,
}

impl TelemetryMetrics for SpyMetrics {
    fn counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryCounter> {
        self.counters.lock().push(name.to_owned());
        self.inner.counter(name, options)
    }

    fn up_down_counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryUpDownCounter> {
        self.inner.up_down_counter(name, options)
    }

    fn histogram(
        &self,
        name: &str,
        options: Option<&HistogramOptions>,
    ) -> Arc<dyn TelemetryHistogram> {
        self.histograms.lock().push(name.to_owned());
        self.inner.histogram(name, options)
    }
}

#[derive(Clone, Copy, Debug)]
enum Method {
    Stream,
    StreamSimple,
    StreamDeferred,
}

async fn observes_without_changing_delivered_events_or_results(method: Method) {
    let telemetry = InMemoryTelemetryContext::new();
    let result = message(StopReason::Stop);
    let (models, stream_events) = setup(result.clone());
    telemetry
        .start_span(SpanOptions::new("caller"), |parent| async move {
            let stream = match method {
                Method::StreamDeferred => {
                    models.stream_deferred(&model(), &handle(), deferred_options(&parent))
                }
                Method::Stream => {
                    let mut options = stream_options(&parent);
                    options.extra.insert("reasoning".to_owned(), json!("high"));
                    models.stream(&model(), options)
                }
                Method::StreamSimple => {
                    let mut options = simple_options(&parent);
                    options.reasoning = Some(ThinkingLevel::High);
                    models.stream_simple(&model(), options)
                }
            };
            let mut received = Vec::new();
            let mut iterator = stream.iter();
            while let Some(event) = iterator.next().await {
                received.push(event);
            }
            let received: Vec<_> = received.iter().map(untimed_event).collect();
            assert_eq!(received, stream_events);
            assert_eq!(untimed(&stream.result().await), result);
            Ok::<(), Infallible>(())
        })
        .await
        .unwrap();
    settled(&telemetry).await;
    let spans = telemetry.get_spans();
    let (parent, span) = (&spans[0], &spans[1]);
    assert_eq!(
        span.name,
        if matches!(method, Method::StreamDeferred) {
            "pi.ai.poll"
        } else {
            "pi.ai.request"
        }
    );
    assert_eq!(span.parent_id, Some(parent.id));
    let mut expected = json!({
        "provider": "test",
        "api": "telemetry-test",
        "model": "model",
    });
    if !matches!(method, Method::StreamDeferred) {
        expected["reasoning"] = json!("high");
    }
    for (name, value) in [
        ("stop", json!("stop")),
        ("usage.input", json!(11)),
        ("usage.output", json!(22)),
        ("usage.cache_read", json!(33)),
        ("usage.cache_write", json!(44)),
        ("cost.total", json!(1)),
        ("response.id", json!("response")),
    ] {
        expected[name] = value;
    }
    assert_eq!(span.attributes, attributes(expected));
    assert_eq!(
        span.events,
        vec![
            recorded_event("pi.ai.first_chunk", json!({})),
            recorded_event(
                "pi.ai.block",
                json!({ "type": "text", "index": 0, "chars": 11 })
            ),
            recorded_event(
                "pi.ai.block",
                json!({ "type": "thinking", "index": 1, "chars": 15 })
            ),
            recorded_event(
                "pi.ai.block",
                json!({ "type": "tool_call", "index": 2, "chars": 27, "tool": "lookup" })
            ),
        ]
    );
    let serialized = serde_json::to_string(span).unwrap();
    for secret in [
        "text-secret",
        "thinking-secret",
        "argument-secret",
        "call-secret",
        "deferred-secret",
    ] {
        assert!(!serialized.contains(secret), "{secret} in {serialized}");
    }
    let measurements = telemetry.get_metrics();
    assert_eq!(measurements.len(), 7);
    assert_eq!(
        measurements
            .iter()
            .filter(|measurement| measurement.kind == MetricKind::Counter)
            .map(|measurement| measurement.value)
            .collect::<Vec<_>>(),
        vec![11.0, 22.0, 33.0, 44.0, 1.0]
    );
    for measurement in &measurements {
        let mut keys: Vec<_> = measurement.attributes.keys().cloned().collect();
        keys.sort();
        let expected: &[&str] = match measurement.name.as_str() {
            "pi.ai.tokens" => &["kind", "model", "provider"],
            "pi.ai.request.duration" => &["model", "provider", "stop"],
            _ => &["model", "provider"],
        };
        assert_eq!(keys, expected);
        if measurement.kind == MetricKind::Histogram {
            assert_eq!(measurement.context.as_ref(), Some(&span.context));
        }
    }
}

async fn reports_status_without_error_attributes_or_events(reason: StopReason) {
    let telemetry = InMemoryTelemetryContext::new();
    let result = AssistantMessage {
        error_message: Some("error-secret".to_owned()),
        ..message(reason)
    };
    let (models, _) = setup(result.clone());
    let received = telemetry
        .start_span(SpanOptions::new("caller"), |span| async move {
            Ok::<_, Infallible>(
                models
                    .complete_simple(&model(), simple_options(&span))
                    .await,
            )
        })
        .await
        .unwrap();
    assert_eq!(untimed(&received), result);
    settled(&telemetry).await;
    let span = &telemetry.get_spans()[1];
    assert_eq!(
        span.status,
        if reason == StopReason::Error {
            SpanStatus::Error {
                error: Some(SpanError {
                    name: "provider_error".to_owned(),
                    message: "error-secret".to_owned(),
                }),
            }
        } else {
            SpanStatus::Ok
        }
    );
    let stop = if reason == StopReason::Error {
        "error"
    } else {
        "aborted"
    };
    assert_eq!(span.attributes["stop"], AttributeValue::from(stop));
    assert!(
        !serde_json::to_string(&span.attributes)
            .unwrap()
            .contains("error-secret")
    );
    assert!(
        !serde_json::to_string(&span.events)
            .unwrap()
            .contains("error-secret")
    );
    if reason == StopReason::Aborted {
        assert!(
            !serde_json::to_string(span)
                .unwrap()
                .contains("error-secret")
        );
    }
}

async fn bounds_poll_error_messages(missing: bool) {
    let telemetry = InMemoryTelemetryContext::new();
    let mut result = message(StopReason::Error);
    if !missing {
        result.error_message = Some(format!("{}discarded-tail", "x".repeat(500)));
    }
    let (models, _) = setup(result.clone());
    let received = telemetry
        .start_span(SpanOptions::new("caller"), |span| async move {
            Ok::<_, Infallible>(
                models
                    .fetch_deferred(&model(), &handle(), deferred_options(&span))
                    .await,
            )
        })
        .await
        .unwrap();
    assert_eq!(untimed(&received), result);
    settled(&telemetry).await;
    let span = &telemetry.get_spans()[1];
    assert_eq!(
        span.status,
        SpanStatus::Error {
            error: Some(SpanError {
                name: "provider_error".to_owned(),
                message: if missing {
                    String::new()
                } else {
                    "x".repeat(500)
                },
            }),
        }
    );
    assert!(
        !serde_json::to_string(span)
            .unwrap()
            .contains("discarded-tail")
    );
    assert!(
        !serde_json::to_string(&span.attributes)
            .unwrap()
            .contains("xxx")
    );
    assert!(!serde_json::to_string(&span.events).unwrap().contains("xxx"));
}

async fn records_usage_for_a_poll_only_when_final(reason: StopReason) {
    let telemetry = InMemoryTelemetryContext::new();
    let (models, _) = setup(message(reason));
    telemetry
        .start_span(SpanOptions::new("caller"), |span| async move {
            Ok::<_, Infallible>(
                models
                    .fetch_deferred(&model(), &handle(), deferred_options(&span))
                    .await,
            )
        })
        .await
        .unwrap();
    settled(&telemetry).await;
    let counters = telemetry
        .get_metrics()
        .into_iter()
        .filter(|metric| metric.kind == MetricKind::Counter)
        .count();
    assert_eq!(
        counters,
        if matches!(reason, StopReason::Pending | StopReason::Deferred) {
            0
        } else {
            5
        }
    );
}

mod ai_telemetry {
    use super::*;

    // stand-in until ai-api-shared: `Models.stream` and `createProvider`.
    #[tokio::test]
    async fn observes_stream_without_changing_delivered_events_or_results() {
        observes_without_changing_delivered_events_or_results(Method::Stream).await;
    }

    // stand-in until ai-api-shared: `Models.streamSimple` and `createProvider`.
    #[tokio::test]
    async fn observes_streamsimple_without_changing_delivered_events_or_results() {
        observes_without_changing_delivered_events_or_results(Method::StreamSimple).await;
    }

    // stand-in until ai-api-shared: `Models.streamDeferred` and `createProvider`.
    #[tokio::test]
    async fn observes_streamdeferred_without_changing_delivered_events_or_results() {
        observes_without_changing_delivered_events_or_results(Method::StreamDeferred).await;
    }

    // stand-in until ai-api-shared: `Models.completeSimple` and `createProvider`.
    #[tokio::test]
    async fn reports_error_status_without_error_attributes_or_events() {
        reports_status_without_error_attributes_or_events(StopReason::Error).await;
    }

    // stand-in until ai-api-shared: `Models.completeSimple` and `createProvider`.
    #[tokio::test]
    async fn reports_aborted_status_without_error_attributes_or_events() {
        reports_status_without_error_attributes_or_events(StopReason::Aborted).await;
    }

    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn bounds_poll_error_messages_including_missing_messages_missing_false() {
        bounds_poll_error_messages(false).await;
    }

    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn bounds_poll_error_messages_including_missing_messages_missing_true() {
        bounds_poll_error_messages(true).await;
    }

    // #9265
    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn keeps_a_bounded_error_message_that_does_not_hold_the_provider_s_whole_message_alive() {
        let telemetry = InMemoryTelemetryContext::new();
        {
            let mut result = message(StopReason::Error);
            result.error_message = Some(format!("{}tail", "x".repeat(4_000_000)));
            let (models, _) = setup(result);
            telemetry
                .start_span(SpanOptions::new("caller"), |span| async move {
                    Ok::<_, Infallible>(
                        models
                            .fetch_deferred(&model(), &handle(), deferred_options(&span))
                            .await,
                    )
                })
                .await
                .unwrap();
            settled(&telemetry).await;
        }
        let span = &telemetry.get_spans()[1];
        assert_eq!(
            span.status,
            SpanStatus::Error {
                error: Some(SpanError {
                    name: "provider_error".to_owned(),
                    message: "x".repeat(500),
                }),
            }
        );
        // The span keeps only the bounded message, not the 4 MB one.
        assert!(serde_json::to_string(span).unwrap().len() < 2_000_000);
    }

    // stand-in until ai-api-shared: `Models.complete` with no provider, its setup dispatch and the
    // "Unknown provider: test" text.
    #[tokio::test]
    async fn includes_setup_failures_and_omits_non_scalar_native_reasoning() {
        let telemetry = InMemoryTelemetryContext::new();
        let models = Models::new();
        let result = telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                let mut options = stream_options(&span);
                options
                    .extra
                    .insert("reasoning".to_owned(), json!({ "effort": "native-secret" }));
                Ok::<_, Infallible>(models.complete(&model(), options).await)
            })
            .await
            .unwrap();
        assert_eq!(result.stop_reason, StopReason::Error);
        settled(&telemetry).await;
        let span = &telemetry.get_spans()[1];
        assert!(!span.attributes.contains_key("reasoning"));
        assert_eq!(
            span.events,
            vec![recorded_event("pi.ai.first_chunk", json!({}))]
        );
        assert_eq!(
            span.status,
            SpanStatus::Error {
                error: Some(SpanError {
                    name: "provider_error".to_owned(),
                    message: "Unknown provider: test".to_owned(),
                }),
            }
        );
        assert!(
            !serde_json::to_string(&span.attributes)
                .unwrap()
                .contains("Unknown provider")
        );
        assert!(
            !serde_json::to_string(span)
                .unwrap()
                .contains("native-secret")
        );
    }

    // Upstream's tool call has an `arguments` getter that throws; a Rust observer only gets the event, and the check
    // is that the recorded blocks carry no arguments.
    #[tokio::test]
    async fn counts_interleaved_tool_deltas_independently_without_reading_arguments() {
        let telemetry = InMemoryTelemetryContext::new();
        let result = message(StopReason::Stop);
        telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                let options = ObservedRequestOptions {
                    telemetry: Some(span),
                    reasoning: None,
                };
                let mut observer = observe_model_request(&model(), Some(&options), false);
                let tool_call = ToolCall::new(
                    "call",
                    "lookup",
                    serde_json::Map::from_iter([("value".to_owned(), json!("argument-secret"))]),
                );
                for (index, delta) in [(2, "ab"), (3, "123"), (2, "c")] {
                    observer.on_event(&AssistantMessageEvent::ToolcallDelta {
                        content_index: index,
                        delta: delta.to_owned(),
                        partial: result.clone(),
                    });
                }
                for index in [3, 2, 4] {
                    observer.on_event(&AssistantMessageEvent::ToolcallEnd {
                        content_index: index,
                        tool_call: tool_call.clone(),
                        partial: result.clone(),
                    });
                }
                observer.on_result(Some(&result));
                Ok::<(), Infallible>(())
            })
            .await
            .unwrap();
        settled(&telemetry).await;
        let span = &telemetry.get_spans()[1];
        assert_eq!(
            span.events[1..],
            [
                recorded_event(
                    "pi.ai.block",
                    json!({ "type": "tool_call", "index": 3, "chars": 3, "tool": "lookup" })
                ),
                recorded_event(
                    "pi.ai.block",
                    json!({ "type": "tool_call", "index": 2, "chars": 3, "tool": "lookup" })
                ),
                recorded_event(
                    "pi.ai.block",
                    json!({ "type": "tool_call", "index": 4, "chars": 0, "tool": "lookup" })
                ),
            ]
        );
        assert!(
            !serde_json::to_string(span)
                .unwrap()
                .contains("argument-secret")
        );
    }

    // stand-in until ai-api-shared: `Models.completeSimple` and `createProvider`.
    #[tokio::test]
    async fn supports_a_tracing_only_span_without_metric_capabilities() {
        let adapter = InMemoryTelemetryContext::new();
        let (models, _) = setup(message(StopReason::Stop));
        adapter
            .start_span(SpanOptions::new("caller"), |span| async move {
                let telemetry: Arc<dyn TelemetrySpan> = Arc::new(WithMetrics {
                    inner: span,
                    metrics: None,
                });
                Ok::<_, Infallible>(
                    models
                        .complete_simple(&model(), simple_options(&telemetry))
                        .await,
                )
            })
            .await
            .unwrap();
        settled(&adapter).await;
        assert_eq!(adapter.get_spans().len(), 2);
        assert_eq!(adapter.get_metrics(), vec![]);
    }

    // stand-in until ai-api-shared: `Models.completeSimple` and `createProvider`.
    #[tokio::test]
    async fn defaults_to_no_op_telemetry() {
        let (models, _) = setup(message(StopReason::Stop));
        assert_eq!(
            models
                .complete_simple(&model(), SimpleStreamOptions::default())
                .await
                .stop_reason,
            StopReason::Stop
        );
        assert!(AI_TELEMETRY_SCHEMA.spans["pi.ai.request"].start_attributes["provider"].required);
    }

    #[tokio::test(start_paused = true)]
    async fn records_low_cardinality_metrics_with_monotonic_durations() {
        let telemetry = InMemoryTelemetryContext::new();
        let result = message(StopReason::Stop);
        telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                let options = ObservedRequestOptions {
                    telemetry: Some(span),
                    reasoning: None,
                };
                let mut observer = observe_model_request(&model(), Some(&options), false);
                tokio::time::advance(Duration::from_millis(25)).await;
                observer.on_event(&AssistantMessageEvent::Start {
                    partial: result.clone(),
                });
                tokio::time::advance(Duration::from_millis(50)).await;
                observer.on_result(Some(&result));
                Ok::<(), Infallible>(())
            })
            .await
            .unwrap();
        settled(&telemetry).await;
        let metrics = telemetry.get_metrics();
        let summary = |name: &str, value: f64, attributes: Value, unit: &str| {
            (
                name.to_owned(),
                value,
                super::attributes(attributes),
                Some(unit.to_owned()),
            )
        };
        let mut expected = vec![
            summary(
                "pi.ai.first_chunk.duration",
                25.0,
                json!({ "provider": "test", "model": "model" }),
                "ms",
            ),
            summary(
                "pi.ai.request.duration",
                75.0,
                json!({ "provider": "test", "model": "model", "stop": "stop" }),
                "ms",
            ),
        ];
        for (kind, value) in [
            ("input", 11.0),
            ("output", 22.0),
            ("cache_read", 33.0),
            ("cache_write", 44.0),
        ] {
            expected.push(summary(
                "pi.ai.tokens",
                value,
                json!({ "provider": "test", "model": "model", "kind": kind }),
                "token",
            ));
        }
        expected.push(summary(
            "pi.ai.cost",
            1.0,
            json!({ "provider": "test", "model": "model" }),
            "USD",
        ));
        assert_eq!(
            metrics
                .iter()
                .map(|metric| (
                    metric.name.clone(),
                    metric.value,
                    metric.attributes.clone(),
                    metric.unit.clone()
                ))
                .collect::<Vec<_>>(),
            expected
        );
        assert!(
            metrics[..2]
                .iter()
                .all(|measurement| measurement.context.is_some())
        );
    }

    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn records_usage_for_a_pending_poll_only_when_final() {
        records_usage_for_a_poll_only_when_final(StopReason::Pending).await;
    }

    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn records_usage_for_a_deferred_poll_only_when_final() {
        records_usage_for_a_poll_only_when_final(StopReason::Deferred).await;
    }

    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn records_usage_for_a_stop_poll_only_when_final() {
        records_usage_for_a_poll_only_when_final(StopReason::Stop).await;
    }

    // stand-in until ai-api-shared: `Models.fetchDeferred` and `createProvider`.
    #[tokio::test]
    async fn records_usage_for_a_error_poll_only_when_final() {
        records_usage_for_a_poll_only_when_final(StopReason::Error).await;
    }

    // stand-in until ai-api-shared: `Models.completeSimple` and `createProvider`.
    #[tokio::test]
    async fn creates_instruments_once_per_metrics_object_across_root_and_child_requests() {
        let telemetry = InMemoryTelemetryContext::new();
        let spy = Arc::new(SpyMetrics {
            inner: telemetry.metrics().expect("the recorder has metrics"),
            histograms: Mutex::new(Vec::new()),
            counters: Mutex::new(Vec::new()),
        });
        let spied = |span: Arc<dyn TelemetrySpan>| -> Arc<dyn TelemetrySpan> {
            Arc::new(WithMetrics {
                inner: span,
                metrics: Some(spy.clone()),
            })
        };
        let (models, _) = setup(message(StopReason::Stop));
        let models = &models;
        telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                Ok::<_, Infallible>(
                    models
                        .complete_simple(&model(), simple_options(&spied(span)))
                        .await,
                )
            })
            .await
            .unwrap();
        telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                Ok::<_, Infallible>(
                    models
                        .fetch_deferred(&model(), &handle(), deferred_options(&spied(span)))
                        .await,
                )
            })
            .await
            .unwrap();
        telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                Ok::<_, Infallible>(
                    models
                        .complete(&model(), stream_options(&spied(span)))
                        .await,
                )
            })
            .await
            .unwrap();
        settled(&telemetry).await;
        assert_eq!(
            *spy.histograms.lock(),
            vec!["pi.ai.request.duration", "pi.ai.first_chunk.duration"]
        );
        assert_eq!(*spy.counters.lock(), vec!["pi.ai.tokens", "pi.ai.cost"]);
        assert_eq!(telemetry.get_metrics().len(), 21);
    }
}

/// An observer that hands what it sees to closures.
type OnEvent = Box<dyn FnMut(&AssistantMessageEvent) + Send>;
type OnResult = Box<dyn FnMut(Option<&AssistantMessage>) + Send>;

struct FnObserver {
    on_event: OnEvent,
    on_result: OnResult,
}

impl LazyStreamObserver for FnObserver {
    fn on_event(&mut self, event: &AssistantMessageEvent) {
        (self.on_event)(event);
    }

    fn on_result(&mut self, result: Option<&AssistantMessage>) {
        (self.on_result)(result);
    }
}

fn done(result: &AssistantMessage) -> AssistantMessageEvent {
    AssistantMessageEvent::Done {
        reason: StopReason::Stop,
        message: result.clone(),
    }
}

mod lazystream_observation {
    use super::*;

    // Upstream's onEvent schedules `stream.result().then(...)`, which runs before the result is observed. Here
    // onEvent checks that the result has resolved by then, which is what makes "resolved" come before "result".
    #[tokio::test]
    async fn uses_one_source_iterator_and_observes_after_push_once_per_terminal_result() {
        let result = message(StopReason::Stop);
        let order = Arc::new(Mutex::new(Vec::<&str>::new()));
        let iterators = Arc::new(AtomicUsize::new(0));
        let source_events = {
            let iterators = iterators.clone();
            let result = result.clone();
            stream::once(async move {
                iterators.fetch_add(1, Ordering::SeqCst);
                stream::iter([done(&result)])
            })
            .flatten()
            .boxed()
        };
        let source_result = result.clone();
        let source = LazySource {
            events: source_events,
            result: Some(async move { source_result }.boxed()),
        };
        let target = Arc::new(std::sync::OnceLock::<AssistantMessageEventStream>::new());
        let observer = FnObserver {
            on_event: {
                let (order, target) = (order.clone(), target.clone());
                Box::new(move |_| {
                    order.lock().push("event");
                    let stream = target.get().expect("the stream exists");
                    if stream.result().now_or_never().is_some() {
                        order.lock().push("resolved");
                    }
                })
            },
            on_result: {
                let (order, result) = (order.clone(), result.clone());
                Box::new(move |received| {
                    assert_eq!(received.map(untimed), Some(result.clone()));
                    order.lock().push("result");
                })
            },
        };
        let stream = lazy_stream(
            &model(),
            async move { Ok(source) },
            Some(Box::new(observer)),
            None,
        );
        let _ = target.set(stream.clone());
        assert_eq!(untimed(&stream.result().await), result);
        for _ in 0..100 {
            if order.lock().len() == 3 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*order.lock(), vec!["event", "resolved", "result"]);
        assert_eq!(iterators.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reports_a_terminal_result_from_an_iterable_without_a_result_method() {
        let result = message(StopReason::Stop);
        let observed = Arc::new(Mutex::new(Vec::<Option<AssistantMessage>>::new()));
        let source = LazySource {
            events: stream::iter([done(&result)]).boxed(),
            result: None,
        };
        let observer = FnObserver {
            on_event: Box::new(|_| {}),
            on_result: {
                let observed = observed.clone();
                Box::new(move |value| observed.lock().push(value.map(untimed)))
            },
        };
        let stream = lazy_stream(
            &model(),
            async move { Ok(source) },
            Some(Box::new(observer)),
            None,
        );
        assert_eq!(untimed(&stream.result().await), result);
        for _ in 0..100 {
            if !observed.lock().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*observed.lock(), vec![Some(result)]);
    }

    #[tokio::test]
    async fn observes_a_result_only_source_once() {
        let result = message(StopReason::Stop);
        let observed = Arc::new(Mutex::new(Vec::<Option<AssistantMessage>>::new()));
        let source_result = result.clone();
        let source = LazySource {
            events: stream::empty().boxed(),
            result: Some(async move { source_result }.boxed()),
        };
        let observer = FnObserver {
            on_event: Box::new(|_| {}),
            on_result: {
                let observed = observed.clone();
                Box::new(move |value| observed.lock().push(value.map(untimed)))
            },
        };
        let stream = lazy_stream(
            &model(),
            async move { Ok(source) },
            Some(Box::new(observer)),
            None,
        );
        assert_eq!(untimed(&stream.result().await), result);
        assert_eq!(*observed.lock(), vec![Some(result)]);
    }

    #[tokio::test]
    async fn reports_setup_failure_events_and_the_result_once() {
        let observed = Arc::new(Mutex::new(Vec::<String>::new()));
        let observer = FnObserver {
            on_event: {
                let observed = observed.clone();
                Box::new(move |event| {
                    let name = match event {
                        AssistantMessageEvent::Error { .. } => "error",
                        _ => "other",
                    };
                    observed.lock().push(name.to_owned());
                })
            },
            on_result: {
                let observed = observed.clone();
                Box::new(move |result| {
                    let reason = result.map_or("missing".to_owned(), |result| {
                        serde_json::to_value(result.stop_reason)
                            .unwrap()
                            .as_str()
                            .unwrap()
                            .to_owned()
                    });
                    observed.lock().push(reason);
                })
            },
        };
        let stream = lazy_stream(
            &model(),
            async { Err::<LazySource, _>("setup-secret".into()) },
            Some(Box::new(observer)),
            None,
        );
        assert_eq!(
            stream.result().await.error_message.as_deref(),
            Some("setup-secret")
        );
        assert_eq!(*observed.lock(), vec!["error", "error"]);
    }
}
