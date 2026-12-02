//! Port of packages/telemetry/src/memory.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The module's `WeakMap` from contexts to carriers is [`context_carrier`], which downcasts a context to this
//!   adapter's span and extracted-parent types; any recorder's contexts are found, as with the shared `WeakMap`.
//! - `InMemoryTelemetryContext::new` returns an `Arc`, so the recorder can hand itself out as its own `metrics`,
//!   `propagation` and root context.
//! - A test replaces the recorder's methods with `vi.spyOn(telemetry.propagation, ...)`, which every span, extracted
//!   parent and `extract(undefined)` root sees, since they all hand out the recorder as their `propagation`. Rust
//!   methods cannot be replaced, so [`InMemoryTelemetryContext::set_propagation`] replaces the propagation the
//!   recorder and everything it made hand out, for a wrapper that calls the recorder's own `inject` and `extract`.
//! - `Date.now()` and `performance.now()` are `pi_js::globals`, which tests replace as upstream's tests spy on the
//!   globals. `performance.timeOrigin` is `pi_js::globals::time_origin`, which reads the system clocks and not the
//!   replaced globals, as vitest's spies leave `performance.timeOrigin` alone. `telemetry_now` reads both clocks
//!   while it holds the anchor's lock, so concurrent callers do not anchor on stale readings.
//! - `findTraces` reads its cursor as upstream's `JSON.parse(cursor) as [number, string]` does ([`TraceCursor`]): text
//!   that is not JSON fails with V8's `SyntaxError` (`pi_js::json_parse`), and JSON of another shape is indexed and
//!   compared with JavaScript's coercions. With `limit: 0` and matches it fails with the `TypeError` upstream throws
//!   reading the last trace of the empty page.

use std::any::Any;
use std::cmp::Ordering;
use std::sync::{Arc, LazyLock, Weak};

use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_js::AbortReason;
use pi_js::globals::{date_now, performance_now, time_origin};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::metrics::{
    HistogramOptions, InstrumentOptions, MetricKind, TelemetryCounter, TelemetryHistogram,
    TelemetryMetrics, TelemetryUpDownCounter,
};
use crate::noop::NOOP_TELEMETRY_CONTEXT;
use crate::{
    AttributeValue, FoundTraces, MetricQuery, SpanAttributes, SpanCallback, SpanLink, SpanOptions,
    SpanStatus, StoredMetric, StoredSpan, StoredSpanEvent, StoredSpanLink, StoredTrace,
    TelemetryCarrier, TelemetryContext, TelemetryPropagation, TelemetrySpan, TelemetryStore,
    TraceQuery,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordedTelemetryEvent {
    pub name: String,
    pub attributes: SpanAttributes,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordedTelemetryLink {
    pub context: TelemetryCarrier,
    pub attributes: SpanAttributes,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedTelemetrySpan {
    pub id: u64,
    /// Local parent ID, or null for roots and parents owned by another recorder.
    pub parent_id: Option<u64>,
    pub context: TelemetryCarrier,
    pub parent_context: Option<TelemetryCarrier>,
    pub links: Vec<RecordedTelemetryLink>,
    pub name: String,
    pub attributes: SpanAttributes,
    pub events: Vec<RecordedTelemetryEvent>,
    pub status: SpanStatus,
    pub settled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_sequence: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordedTelemetryMeasurement {
    pub kind: MetricKind,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundaries: Option<Vec<f64>>,
    pub value: f64,
    pub attributes: SpanAttributes,
    pub context: Option<TelemetryCarrier>,
}

#[derive(Debug, Clone)]
struct MutableRecordedTelemetryEvent {
    time_ms: f64,
    name: String,
    attributes: SpanAttributes,
}

#[derive(Debug, Clone)]
struct MutableRecordedTelemetrySpan {
    started_ms: f64,
    clock: f64,
    ended_ms: Option<f64>,
    id: u64,
    parent_id: Option<u64>,
    context: TelemetryCarrier,
    parent_context: Option<TelemetryCarrier>,
    links: Vec<RecordedTelemetryLink>,
    name: String,
    attributes: SpanAttributes,
    events: Vec<MutableRecordedTelemetryEvent>,
    status: SpanStatus,
    explicit_status: bool,
    settled: bool,
    end_sequence: Option<u64>,
}

#[derive(Clone)]
struct InMemoryParent {
    context: TelemetryCarrier,
    local_id: Option<u64>,
    /// The parent's index in the recorder's spans, for a local span.
    span: Option<usize>,
}

const SCOPE_KEY: &str = "pi-memory-scope";
const SPAN_KEY: &str = "pi-memory-span";
const TRACE_KEY: &str = "pi-memory-trace";

/// A carrier's field as a template literal reads it: `undefined` for a missing one.
fn carrier_field(carrier: &TelemetryCarrier, key: &str) -> String {
    carrier
        .get(key)
        .cloned()
        .unwrap_or_else(|| "undefined".to_owned())
}

fn carrier_id(carrier: &TelemetryCarrier) -> String {
    format!(
        "{}:{}",
        carrier_field(carrier, SCOPE_KEY),
        carrier_field(carrier, SPAN_KEY)
    )
}

// The clock of span times: wall-clock milliseconds at microsecond resolution, from the monotonic high-resolution
// clock anchored to the wall clock (`telemetryNow`, also Chord's SQLite store's).

/// How far the anchored clock may part from `Date.now()` before it is anchored anew: more than `Date.now()`'s own
/// truncation to whole milliseconds, less than any step worth following (a wall clock set, a sleep the monotonic
/// clock did not count).
const TOLERANCE_MS: f64 = 10.0;

/// The wall-clock time of `performance.now()`'s zero; `performance.timeOrigin` until the first step is followed.
static ANCHOR: LazyLock<Mutex<f64>> = LazyLock::new(|| Mutex::new(time_origin()));

/// Now as milliseconds since the epoch, rounded to the microsecond: `performance.now()` (monotonic, sub-millisecond)
/// plus an anchor to the wall clock. While the two agree within 10 ms, times in one process keep their order and
/// spacing to the microsecond; past that the clock follows `Date.now()` again, at whole milliseconds. Every adapter
/// of this package and Chord's SQLite store stamp span starts with it, so their times agree.
pub fn telemetry_now() -> f64 {
    // Read the clocks under the lock, so threads that read them at once anchor in the order they read.
    let mut anchor = ANCHOR.lock();
    let clock = performance_now();
    let wall = date_now();
    if (*anchor + clock - wall).abs() > TOLERANCE_MS {
        *anchor = wall - clock;
    }
    microseconds(*anchor + clock)
}

/// JavaScript's `Math.round`: halves round up, toward positive infinity.
fn js_round(value: f64) -> f64 {
    let floor = value.floor();
    if value - floor >= 0.5 {
        floor + 1.0
    } else {
        floor
    }
}

/// `ms` rounded to the microsecond, as span times are.
fn microseconds(ms: f64) -> f64 {
    js_round(ms * 1000.0) / 1000.0
}

/// The carrier of a span or extracted parent of any in-memory recorder: upstream's `contextCarriers.get(context)`.
fn context_carrier(context: &dyn TelemetryContext) -> Option<&TelemetryCarrier> {
    let any: &dyn Any = context;
    if let Some(span) = any.downcast_ref::<InMemorySpan>() {
        return Some(&span.context);
    }
    any.downcast_ref::<InMemoryExtractedParent>()
        .map(|parent| &parent.context)
}

struct InMemoryTelemetryState {
    /// The recorder, which is the `metrics` and `propagation` of every span it starts.
    recorder: Weak<InMemoryTelemetryContext>,
    /// What replaces the recorder as the `propagation` of itself and of everything it made, for tests
    /// ([`InMemoryTelemetryContext::set_propagation`]).
    spied_propagation: Mutex<Option<Arc<dyn TelemetryPropagation>>>,
    scope: String,
    records: Mutex<InMemoryRecords>,
}

struct InMemoryRecords {
    spans: Vec<MutableRecordedTelemetrySpan>,
    measurements: Vec<InMemoryMeasurement>,
    next_span_id: u64,
    next_end_sequence: u64,
}

struct InMemoryMeasurement {
    interval_ms: f64,
    measurement: RecordedTelemetryMeasurement,
}

impl InMemoryTelemetryState {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        self.recorder
            .upgrade()
            .map(|recorder| recorder as Arc<dyn TelemetryMetrics>)
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        if let Some(spied) = &*self.spied_propagation.lock() {
            return Some(spied.clone());
        }
        self.recorder
            .upgrade()
            .map(|recorder| recorder as Arc<dyn TelemetryPropagation>)
    }
}

/// Upstream drops `undefined` values and copies arrays; Rust attributes hold no `undefined` and clone deeply.
fn copy_attributes(attributes: Option<&SpanAttributes>) -> SpanAttributes {
    attributes.cloned().unwrap_or_default()
}

fn copy_link(link: &SpanLink) -> Option<RecordedTelemetryLink> {
    context_carrier(&*link.context).map(|context| RecordedTelemetryLink {
        context: context.clone(),
        attributes: copy_attributes(link.attributes.as_ref()),
    })
}

fn copy_status(status: &SpanStatus) -> SpanStatus {
    status.clone()
}

fn create_span(
    state: &InMemoryTelemetryState,
    records: &mut InMemoryRecords,
    parent: Option<&InMemoryParent>,
    options: &SpanOptions,
) -> MutableRecordedTelemetrySpan {
    let name = options.name.clone();
    let attributes = copy_attributes(options.attributes.as_ref());
    let mut links = Vec::new();
    for link in &options.links {
        if let Some(copy) = copy_link(link) {
            links.push(copy);
        }
    }
    let id = records.next_span_id;
    records.next_span_id += 1;
    let trace = parent
        .and_then(|parent| parent.context.get(TRACE_KEY).cloned())
        .unwrap_or_else(|| format!("{}:{id}", state.scope));
    MutableRecordedTelemetrySpan {
        started_ms: telemetry_now(),
        clock: performance_now(),
        ended_ms: None,
        id,
        parent_id: parent.and_then(|parent| parent.local_id),
        context: TelemetryCarrier::from([
            (SCOPE_KEY.to_owned(), state.scope.clone()),
            (SPAN_KEY.to_owned(), id.to_string()),
            (TRACE_KEY.to_owned(), trace),
        ]),
        parent_context: parent.map(|parent| parent.context.clone()),
        links,
        name,
        attributes,
        events: Vec::new(),
        status: SpanStatus::Ok,
        explicit_status: false,
        settled: false,
        end_sequence: None,
    }
}

/// A span started under a settled span: upstream's `{ ...noop, metrics, propagation, startSpan }`.
struct InMemoryInertSpan {
    state: Arc<InMemoryTelemetryState>,
}

impl TelemetryContext for InMemoryInertSpan {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        self.state.metrics()
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        self.state.propagation()
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        start_inert_span(self.state.clone(), options, callback)
    }
}

impl TelemetrySpan for InMemoryInertSpan {
    fn add_link(&self, link: &SpanLink) {
        NOOP_TELEMETRY_CONTEXT.add_link(link);
    }

    fn add_event(
        &self,
        name: &str,
        attributes: Option<&SpanAttributes>,
    ) -> Result<(), AbortReason> {
        NOOP_TELEMETRY_CONTEXT.add_event(name, attributes)
    }

    fn set_attributes(&self, attributes: &SpanAttributes) {
        NOOP_TELEMETRY_CONTEXT.set_attributes(attributes);
    }

    fn set_status(&self, status: &SpanStatus) {
        NOOP_TELEMETRY_CONTEXT.set_status(status);
    }
}

fn start_inert_span<'a>(
    state: Arc<InMemoryTelemetryState>,
    options: SpanOptions,
    callback: SpanCallback<'a>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        NOOP_TELEMETRY_CONTEXT
            .start_span_dyn(
                options,
                Box::new(move |_noop| callback(Arc::new(InMemoryInertSpan { state }))),
            )
            .await;
    })
}

/// A span this recorder records: index `index` of its spans.
struct InMemorySpan {
    state: Arc<InMemoryTelemetryState>,
    index: usize,
    context: TelemetryCarrier,
}

impl InMemorySpan {
    /// Changes the recorded span unless it settled.
    fn record(&self, action: impl FnOnce(&mut MutableRecordedTelemetrySpan)) {
        let mut records = self.state.records.lock();
        let recorded = &mut records.spans[self.index];
        if !recorded.settled {
            action(recorded);
        }
    }
}

impl TelemetryContext for InMemorySpan {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        self.state.metrics()
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        self.state.propagation()
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        let local_id = self.state.records.lock().spans[self.index].id;
        let parent = InMemoryParent {
            context: self.context.clone(),
            local_id: Some(local_id),
            span: Some(self.index),
        };
        start_in_memory_span(self.state.clone(), Some(parent), options, callback)
    }
}

impl TelemetrySpan for InMemorySpan {
    fn add_link(&self, link: &SpanLink) {
        let copy = copy_link(link);
        self.record(|recorded| recorded.links.extend(copy));
    }

    fn add_event(
        &self,
        name: &str,
        attributes: Option<&SpanAttributes>,
    ) -> Result<(), AbortReason> {
        let now = performance_now();
        self.record(|recorded| {
            recorded.events.push(MutableRecordedTelemetryEvent {
                name: name.to_owned(),
                time_ms: microseconds(now - recorded.clock),
                attributes: copy_attributes(attributes),
            });
        });
        Ok(())
    }

    fn set_attributes(&self, attributes: &SpanAttributes) {
        self.record(|recorded| {
            for (name, value) in attributes {
                recorded.attributes.insert(name.clone(), value.clone());
            }
        });
    }

    fn set_status(&self, status: &SpanStatus) {
        self.record(|recorded| {
            recorded.status = copy_status(status);
            recorded.explicit_status = true;
        });
    }
}

fn start_in_memory_span<'a>(
    state: Arc<InMemoryTelemetryState>,
    parent: Option<InMemoryParent>,
    options: SpanOptions,
    callback: SpanCallback<'a>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let parent_settled = parent
            .as_ref()
            .and_then(|parent| parent.span)
            .is_some_and(|index| state.records.lock().spans[index].settled);
        if parent_settled {
            return start_inert_span(state, options, callback).await;
        }

        let (index, context) = {
            let mut records = state.records.lock();
            let recorded_span = create_span(&state, &mut records, parent.as_ref(), &options);
            let context = recorded_span.context.clone();
            records.spans.push(recorded_span);
            (records.spans.len() - 1, context)
        };

        let span = Arc::new(InMemorySpan {
            state: state.clone(),
            index,
            context,
        });
        let outcome = callback(span).await;

        let mut records = state.records.lock();
        let end_sequence = records.next_end_sequence;
        records.next_end_sequence += 1;
        let recorded_span = &mut records.spans[index];
        if let Err(thrown) = outcome
            && !recorded_span.explicit_status
        {
            recorded_span.status = SpanStatus::Error {
                error: thrown.error,
            };
        }
        recorded_span.settled = true;
        recorded_span.ended_ms = Some(microseconds(
            recorded_span.started_ms + performance_now() - recorded_span.clock,
        ));
        recorded_span.end_sequence = Some(end_sequence);
    })
}

/// An instrument of one kind and name: upstream's `createMeasurementRecorder`.
struct InMemoryInstrument {
    state: Arc<InMemoryTelemetryState>,
    kind: MetricKind,
    name: String,
    description: Option<String>,
    unit: Option<String>,
    boundaries: Option<Vec<f64>>,
}

fn create_measurement_recorder(
    state: Arc<InMemoryTelemetryState>,
    kind: MetricKind,
    name: &str,
    options: Option<&HistogramOptions>,
) -> Arc<InMemoryInstrument> {
    let description = options.and_then(|options| options.description.clone());
    let unit = options.and_then(|options| options.unit.clone());
    let boundaries = if kind == MetricKind::Histogram {
        options.and_then(|options| options.boundaries.clone())
    } else {
        None
    };
    Arc::new(InMemoryInstrument {
        state,
        kind,
        name: name.to_owned(),
        description,
        unit,
        boundaries,
    })
}

impl InMemoryInstrument {
    fn measure(
        &self,
        value: f64,
        attributes: Option<&SpanAttributes>,
        context: Option<&dyn TelemetryContext>,
    ) {
        let carrier = context.and_then(context_carrier).cloned();
        let interval_ms = (date_now() / 10_000.0).floor() * 10_000.0;
        self.state
            .records
            .lock()
            .measurements
            .push(InMemoryMeasurement {
                interval_ms,
                measurement: RecordedTelemetryMeasurement {
                    kind: self.kind,
                    name: self.name.clone(),
                    description: self.description.clone(),
                    unit: self.unit.clone(),
                    boundaries: self.boundaries.clone(),
                    value,
                    attributes: copy_attributes(attributes),
                    context: carrier,
                },
            });
    }
}

impl TelemetryCounter for InMemoryInstrument {
    fn add(&self, value: f64, attributes: Option<&SpanAttributes>) -> Result<(), AbortReason> {
        self.measure(value, attributes, None);
        Ok(())
    }
}

impl TelemetryUpDownCounter for InMemoryInstrument {
    fn add(&self, value: f64, attributes: Option<&SpanAttributes>) -> Result<(), AbortReason> {
        self.measure(value, attributes, None);
        Ok(())
    }
}

impl TelemetryHistogram for InMemoryInstrument {
    fn record(
        &self,
        value: f64,
        attributes: Option<&SpanAttributes>,
        context: Option<&dyn TelemetryContext>,
    ) -> Result<(), AbortReason> {
        self.measure(value, attributes, context);
        Ok(())
    }
}

/// A parent extracted from a carrier: upstream's `parent` object in `extract`.
struct InMemoryExtractedParent {
    state: Arc<InMemoryTelemetryState>,
    context: TelemetryCarrier,
    local_id: Option<u64>,
}

impl TelemetryContext for InMemoryExtractedParent {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        self.state.metrics()
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        self.state.propagation()
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        let parent = InMemoryParent {
            context: self.context.clone(),
            local_id: self.local_id,
            span: None,
        };
        start_in_memory_span(self.state.clone(), Some(parent), options, callback)
    }
}

/// A random UUID: `crypto.randomUUID()`.
fn random_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Backend-neutral reference implementation that records spans in process memory.
/// Create a fresh instance to isolate tests or independent recording scopes.
pub struct InMemoryTelemetryContext {
    state: Arc<InMemoryTelemetryState>,
}

impl InMemoryTelemetryContext {
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> Arc<Self> {
        Arc::new_cyclic(|recorder| Self {
            state: Arc::new(InMemoryTelemetryState {
                recorder: recorder.clone(),
                spied_propagation: Mutex::new(None),
                scope: random_uuid(),
                records: Mutex::new(InMemoryRecords {
                    spans: Vec::new(),
                    measurements: Vec::new(),
                    next_span_id: 1,
                    next_end_sequence: 1,
                }),
            }),
        })
    }

    /// Hand out `propagation` instead of this recorder as the `propagation` of the recorder, its spans, the parents it
    /// extracts and the root `extract` falls back to; `None` hands out the recorder again. For tests, as upstream's
    /// `vi.spyOn(telemetry.propagation, ...)` and `mockRestore()`: a spy wraps the recorder's own
    /// [`TelemetryPropagation`] methods and sees every call made through any of them.
    pub fn set_propagation(&self, propagation: Option<Arc<dyn TelemetryPropagation>>) {
        *self.state.spied_propagation.lock() = propagation;
    }

    fn this(&self) -> Arc<Self> {
        self.state
            .recorder
            .upgrade()
            .expect("an in-memory recorder lives in its Arc")
    }
}

impl TelemetryContext for InMemoryTelemetryContext {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        Some(self.this())
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        self.state.propagation()
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        start_in_memory_span(self.state.clone(), None, options, callback)
    }
}

impl TelemetryPropagation for InMemoryTelemetryContext {
    /// Returns a detached carrier for a known span or extracted parent, including settled spans.
    fn inject(&self, context: &dyn TelemetryContext) -> Option<TelemetryCarrier> {
        context_carrier(context).cloned()
    }

    /// Missing or non-string carrier identities fall back to this recorder's root context.
    fn extract(&self, carrier: Option<&TelemetryCarrier>) -> Arc<dyn TelemetryContext> {
        let field = |key: &str| carrier.and_then(|carrier| carrier.get(key)).cloned();
        let (Some(scope), Some(span), Some(trace_id)) =
            (field(SCOPE_KEY), field(SPAN_KEY), field(TRACE_KEY))
        else {
            return self.this();
        };
        let local_id = if scope == self.state.scope {
            span.parse::<u64>().ok()
        } else {
            None
        };
        let context = TelemetryCarrier::from([
            (SCOPE_KEY.to_owned(), scope),
            (SPAN_KEY.to_owned(), span),
            (TRACE_KEY.to_owned(), trace_id),
        ]);
        Arc::new(InMemoryExtractedParent {
            state: self.state.clone(),
            context,
            local_id,
        })
    }
}

impl TelemetryMetrics for InMemoryTelemetryContext {
    fn counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryCounter> {
        let options = options.map(HistogramOptions::from);
        create_measurement_recorder(
            self.state.clone(),
            MetricKind::Counter,
            name,
            options.as_ref(),
        )
    }

    fn up_down_counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryUpDownCounter> {
        let options = options.map(HistogramOptions::from);
        create_measurement_recorder(
            self.state.clone(),
            MetricKind::UpDownCounter,
            name,
            options.as_ref(),
        )
    }

    fn histogram(
        &self,
        name: &str,
        options: Option<&HistogramOptions>,
    ) -> Arc<dyn TelemetryHistogram> {
        create_measurement_recorder(self.state.clone(), MetricKind::Histogram, name, options)
    }
}

impl InMemoryTelemetryContext {
    fn stored_spans(&self) -> Vec<StoredSpan> {
        let records = self.state.records.lock();
        let mut spans: Vec<StoredSpan> = records
            .spans
            .iter()
            .filter(|span| span.settled)
            .map(|span| StoredSpan {
                id: carrier_id(&span.context),
                trace_id: carrier_field(&span.context, TRACE_KEY),
                parent_id: span.parent_context.as_ref().map(carrier_id),
                name: span.name.clone(),
                started_ms: span.started_ms,
                ended_ms: span.ended_ms.unwrap_or(f64::NAN),
                attributes: copy_attributes(Some(&span.attributes)),
                events: span
                    .events
                    .iter()
                    .map(|event| StoredSpanEvent {
                        name: event.name.clone(),
                        time_ms: event.time_ms,
                        attributes: copy_attributes(Some(&event.attributes)),
                    })
                    .collect(),
                links: span
                    .links
                    .iter()
                    .map(|link| StoredSpanLink {
                        trace_id: carrier_field(&link.context, TRACE_KEY),
                        span_id: carrier_id(&link.context),
                        attributes: Some(copy_attributes(Some(&link.attributes))),
                    })
                    .collect(),
                status: copy_status(&span.status),
            })
            .collect();
        spans.sort_by(|a, b| {
            a.started_ms
                .partial_cmp(&b.started_ms)
                .unwrap_or(Ordering::Equal)
                .then_with(|| compare_strings(&a.id, &b.id))
        });
        spans
    }
}

/// JavaScript's `<` and `>` on strings: UTF-16 code unit order.
fn compare_strings(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// JavaScript's `===` between a stored attribute value and a query value: arrays are never equal to another array.
fn strictly_equal(stored: Option<&AttributeValue>, value: &AttributeValue) -> bool {
    match (stored, value) {
        (Some(AttributeValue::String(a)), AttributeValue::String(b)) => a == b,
        (Some(AttributeValue::Number(a)), AttributeValue::Number(b)) => a == b,
        (Some(AttributeValue::Boolean(a)), AttributeValue::Boolean(b)) => a == b,
        _ => false,
    }
}

fn matches_attributes(
    attributes: &SpanAttributes,
    query: Option<&IndexMap<String, AttributeValue>>,
) -> bool {
    query.is_none_or(|query| {
        query
            .iter()
            .all(|(key, value)| strictly_equal(attributes.get(key), value))
    })
}

/// The `TypeError` JavaScript throws reading a property of `undefined`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct TypeError {
    pub message: String,
}

/// `JSON.parse(query.cursor) as [number, string]` as `findTraces` reads it: `after[0]` and `after[1]`, `None` where
/// JavaScript reads `undefined`. A cursor that parses to a falsy value (`null`, `0`, `false`, `""`) is no cursor.
struct TraceCursor {
    started_ms: Option<Value>,
    trace_id: Option<Value>,
}

impl TraceCursor {
    fn parse(cursor: &str) -> Result<Option<Self>, AbortReason> {
        let after = pi_js::json_parse(cursor).map_err(AbortReason::error)?;
        let truthy = match &after {
            Value::Null => false,
            Value::Bool(flag) => *flag,
            Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
            Value::String(text) => !text.is_empty(),
            Value::Array(_) | Value::Object(_) => true,
        };
        Ok(truthy.then(|| Self {
            started_ms: js_index(&after, 0),
            trace_id: js_index(&after, 1),
        }))
    }

    /// `first.startedMs < after[0] || (first.startedMs === after[0] && trace.traceId > after[1])`.
    fn admits(&self, started_ms: f64, trace_id: &str) -> bool {
        started_ms < js_to_number(self.started_ms.as_ref())
            || (self
                .started_ms
                .as_ref()
                .and_then(Value::as_f64)
                .is_some_and(|after| started_ms == after)
                && js_string_greater_than(trace_id, self.trace_id.as_ref()))
    }
}

/// `value[index]` of a JSON value: an array's item, a string's UTF-16 code unit, an object's member named by the index.
fn js_index(value: &Value, index: usize) -> Option<Value> {
    match value {
        Value::Array(items) => items.get(index).cloned(),
        Value::String(text) => text
            .encode_utf16()
            .nth(index)
            .map(|unit| Value::String(String::from_utf16_lossy(&[unit]))),
        Value::Object(members) => members.get(&index.to_string()).cloned(),
        Value::Null | Value::Bool(_) | Value::Number(_) => None,
    }
}

/// `Number(value)` of a JSON value or `undefined`; arrays and objects convert through their string.
fn js_to_number(value: Option<&Value>) -> f64 {
    match value {
        None => f64::NAN,
        Some(Value::Null) => 0.0,
        Some(Value::Bool(flag)) => f64::from(u8::from(*flag)),
        Some(Value::Number(number)) => number.as_f64().unwrap_or(f64::NAN),
        Some(value) => pi_js::string_to_number(&pi_js::abort::json_string(value)),
    }
}

/// `text > value`: string order when `value` converts to a string (strings, arrays, objects), else numbers.
fn js_string_greater_than(text: &str, value: Option<&Value>) -> bool {
    match value {
        Some(value @ (Value::String(_) | Value::Array(_) | Value::Object(_))) => {
            compare_strings(text, &pi_js::abort::json_string(value)) == Ordering::Greater
        }
        value => pi_js::string_to_number(text) > js_to_number(value),
    }
}

impl TelemetryStore for InMemoryTelemetryContext {
    fn get_trace<'a>(
        &'a self,
        trace_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredTrace>, AbortReason>> {
        Box::pin(async move {
            let spans: Vec<StoredSpan> = self
                .stored_spans()
                .into_iter()
                .filter(|span| span.trace_id == trace_id)
                .collect();
            Ok((!spans.is_empty()).then(|| StoredTrace {
                trace_id: trace_id.to_owned(),
                spans,
            }))
        })
    }

    fn find_traces<'a>(
        &'a self,
        query: &'a TraceQuery,
    ) -> BoxFuture<'a, Result<FoundTraces, AbortReason>> {
        Box::pin(async move {
            let limit = query.limit.unwrap_or(20);
            let after = match &query.cursor {
                Some(cursor) => TraceCursor::parse(cursor)?,
                None => None,
            };
            let mut grouped: IndexMap<String, StoredTrace> = IndexMap::new();
            for span in self.stored_spans() {
                grouped
                    .entry(span.trace_id.clone())
                    .or_insert_with(|| StoredTrace {
                        trace_id: span.trace_id.clone(),
                        spans: Vec::new(),
                    })
                    .spans
                    .push(span);
            }
            let mut matches: Vec<StoredTrace> = grouped
                .into_values()
                .filter(|trace| {
                    let first = &trace.spans[0];
                    query.name.as_ref().is_none_or(|name| &first.name == name)
                        && query.start_min.is_none_or(|min| first.started_ms >= min)
                        && query.start_max.is_none_or(|max| first.started_ms <= max)
                        && after
                            .as_ref()
                            .is_none_or(|after| after.admits(first.started_ms, &trace.trace_id))
                        && (!query.errors
                            || trace
                                .spans
                                .iter()
                                .any(|span| matches!(span.status, SpanStatus::Error { .. })))
                        && (query.attributes.is_none()
                            || trace.spans.iter().any(|span| {
                                matches_attributes(&span.attributes, query.attributes.as_ref())
                            }))
                })
                .collect();
            matches.sort_by(|a, b| {
                b.spans[0]
                    .started_ms
                    .partial_cmp(&a.spans[0].started_ms)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| compare_strings(&a.trace_id, &b.trace_id))
            });
            let more = matches.len() > limit;
            matches.truncate(limit);
            let cursor = if more {
                // `traces.at(-1)!` is undefined on the empty page of `limit: 0`.
                let Some(last) = matches.last() else {
                    return Err(AbortReason::error(TypeError {
                        message: "Cannot read properties of undefined (reading 'spans')".to_owned(),
                    }));
                };
                pi_js::to_string(&(last.spans[0].started_ms, &last.trace_id)).ok()
            } else {
                None
            };
            Ok(FoundTraces {
                traces: matches,
                cursor,
            })
        })
    }

    /// Read raw measurements as count-one rows, without changing getMetrics() snapshots.
    fn find_metrics<'a>(
        &'a self,
        query: &'a MetricQuery,
    ) -> BoxFuture<'a, Result<Vec<StoredMetric>, AbortReason>> {
        Box::pin(async move {
            let records = self.state.records.lock();
            Ok(records
                .measurements
                .iter()
                .filter(
                    |InMemoryMeasurement {
                         interval_ms,
                         measurement,
                     }| {
                        measurement.name == query.name
                            && query.start_min.is_none_or(|min| *interval_ms >= min)
                            && query.start_max.is_none_or(|max| *interval_ms <= max)
                            && matches_attributes(
                                &measurement.attributes,
                                query.attributes.as_ref(),
                            )
                    },
                )
                .map(
                    |InMemoryMeasurement {
                         interval_ms,
                         measurement,
                     }| StoredMetric {
                        interval_ms: *interval_ms,
                        name: measurement.name.clone(),
                        kind: measurement.kind,
                        unit: measurement.unit.clone(),
                        attributes: copy_attributes(Some(&measurement.attributes)),
                        count: 1.0,
                        sum: measurement.value,
                        min: measurement.value,
                        max: measurement.value,
                    },
                )
                .collect())
        })
    }
}

impl InMemoryTelemetryContext {
    /// Returns detached measurements in recording order, without aggregation.
    pub fn get_metrics(&self) -> Vec<RecordedTelemetryMeasurement> {
        let records = self.state.records.lock();
        records
            .measurements
            .iter()
            .map(|measurement| measurement.measurement.clone())
            .collect()
    }

    /// Returns detached snapshots in span-start order.
    pub fn get_spans(&self) -> Vec<RecordedTelemetrySpan> {
        let records = self.state.records.lock();
        records
            .spans
            .iter()
            .map(|span| RecordedTelemetrySpan {
                id: span.id,
                parent_id: span.parent_id,
                context: span.context.clone(),
                parent_context: span.parent_context.clone(),
                links: span.links.clone(),
                name: span.name.clone(),
                attributes: span.attributes.clone(),
                events: span
                    .events
                    .iter()
                    .map(|event| RecordedTelemetryEvent {
                        name: event.name.clone(),
                        attributes: event.attributes.clone(),
                    })
                    .collect(),
                status: copy_status(&span.status),
                settled: span.settled,
                end_sequence: span.end_sequence,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::TelemetryContextExt;

    /// Cursors that are not JSON, and JSON of shapes other than `[number, string]`.
    const CURSORS: &[&str] = &[
        "not json",
        "",
        "[1,",
        "{",
        "[1, \"a\"] x",
        "null",
        "0",
        "false",
        "\"\"",
        "5",
        "true",
        "{}",
        "[]",
        "\"ab\"",
        "\"9\"",
        "[1e20]",
        "[1e20, \"\"]",
        "[1e20, null]",
        "[\"1e20\", \"zzz\"]",
        "[[1e20], [\"zzz\"]]",
        "{\"0\": 1e20, \"1\": \"\"}",
        "[null, \"\"]",
        "[true, \"\"]",
    ];

    /// A page's trace names, or the name and message of the error it failed with.
    fn outcome(result: Result<FoundTraces, AbortReason>) -> Value {
        match result {
            Ok(found) => json!({
                "names": found
                    .traces
                    .iter()
                    .map(|trace| trace.spans[0].name.clone())
                    .collect::<Vec<_>>(),
            }),
            Err(error) => {
                let name = if error.downcast_ref::<pi_js::JsonSyntaxError>().is_some() {
                    "SyntaxError"
                } else if error.downcast_ref::<TypeError>().is_some() {
                    "TypeError"
                } else {
                    "Error"
                };
                json!({ "error": { "name": name, "message": error.to_string() } })
            }
        }
    }

    #[tokio::test]
    async fn find_traces_fails_and_reads_cursors_as_upstream_does() {
        let script = format!(
            r#"(async () => {{
                const {{ InMemoryTelemetryContext }} = await import("@earendil-works/pi-telemetry");
                const telemetry = new InMemoryTelemetryContext();
                const outcome = async (query) => {{
                    try {{
                        const found = await telemetry.findTraces(query);
                        return {{ names: found.traces.map((trace) => trace.spans[0].name) }};
                    }} catch (error) {{
                        return {{ error: {{ name: error.name, message: error.message }} }};
                    }}
                }};
                const results = [await outcome({{ limit: 0 }})];
                await telemetry.startSpan({{ name: "a" }}, () => undefined);
                await new Promise((resolve) => setTimeout(resolve, 2));
                await telemetry.startSpan({{ name: "b" }}, () => undefined);
                results.push(await outcome({{ limit: 0 }}));
                results.push(await outcome({{ limit: 0, name: "missing" }}));
                for (const cursor of {cursors}) results.push(await outcome({{ cursor }}));
                return results;
            }})()"#,
            cursors = serde_json::to_string(CURSORS).unwrap(),
        );
        let expected = pi_oracle::Oracle::shared()
            .call("", "eval", &[Value::String(script)])
            .unwrap();

        let telemetry = InMemoryTelemetryContext::new();
        let mut results = vec![outcome(
            telemetry
                .find_traces(&TraceQuery {
                    limit: Some(0),
                    ..TraceQuery::default()
                })
                .await,
        )];
        for name in ["a", "b"] {
            telemetry
                .start_span(SpanOptions::new(name), |_| async {
                    Ok::<_, Infallible>(())
                })
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        results.push(outcome(
            telemetry
                .find_traces(&TraceQuery {
                    limit: Some(0),
                    ..TraceQuery::default()
                })
                .await,
        ));
        results.push(outcome(
            telemetry
                .find_traces(&TraceQuery {
                    limit: Some(0),
                    name: Some("missing".to_owned()),
                    ..TraceQuery::default()
                })
                .await,
        ));
        for cursor in CURSORS {
            results.push(outcome(
                telemetry
                    .find_traces(&TraceQuery {
                        cursor: Some((*cursor).to_owned()),
                        ..TraceQuery::default()
                    })
                    .await,
            ));
        }
        assert_eq!(Value::Array(results.clone()), expected);

        // Upstream's messages, as the oracle gave them when this test was written.
        assert_eq!(results[0], json!({ "names": [] }));
        assert_eq!(
            results[1],
            json!({ "error": {
                "name": "TypeError",
                "message": "Cannot read properties of undefined (reading 'spans')",
            } })
        );
        assert_eq!(results[2], json!({ "names": [] }));
        assert_eq!(
            results[3],
            json!({ "error": {
                "name": "SyntaxError",
                "message": "Unexpected token 'o', \"not json\" is not valid JSON",
            } })
        );
        assert_eq!(
            results[4],
            json!({ "error": { "name": "SyntaxError", "message": "Unexpected end of JSON input" } })
        );
    }

    /// Wraps the recorder's own propagation, as a test's spy does.
    struct Spy(Arc<InMemoryTelemetryContext>);

    impl TelemetryPropagation for Spy {
        fn inject(&self, context: &dyn TelemetryContext) -> Option<TelemetryCarrier> {
            self.0.inject(context)
        }

        fn extract(&self, carrier: Option<&TelemetryCarrier>) -> Arc<dyn TelemetryContext> {
            self.0.extract(carrier)
        }
    }

    fn address<T: ?Sized>(value: &Arc<T>) -> *const () {
        Arc::as_ptr(value) as *const ()
    }

    #[tokio::test]
    async fn the_root_its_spans_and_its_extracted_contexts_hand_out_one_replaceable_propagation() {
        let recorder = InMemoryTelemetryContext::new();
        let spy: Arc<dyn TelemetryPropagation> = Arc::new(Spy(recorder.clone()));
        recorder.set_propagation(Some(spy.clone()));
        let handed_out = |context: &dyn TelemetryContext| address(&context.propagation().unwrap());
        assert_eq!(handed_out(recorder.as_ref()), address(&spy));
        let carrier = recorder
            .start_span(SpanOptions::new("span"), |span| {
                let spy = spy.clone();
                async move {
                    assert_eq!(handed_out(span.as_ref()), address(&spy));
                    Ok::<_, Infallible>(spy.inject(span.as_ref()).unwrap())
                }
            })
            .await
            .unwrap();
        assert_eq!(
            handed_out(spy.extract(Some(&carrier)).as_ref()),
            address(&spy)
        );
        let root = spy.extract(None);
        assert_eq!(address(&root), address(&recorder));
        assert_eq!(handed_out(root.as_ref()), address(&spy));
        recorder.set_propagation(None);
        assert_eq!(handed_out(recorder.as_ref()), address(&recorder));
    }
}
