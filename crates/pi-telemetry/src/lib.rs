//! Port of packages/telemetry/src/index.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `TelemetryContext.startSpan<T>` is generic and an interface method in TypeScript. Rust traits with generic methods
//!   cannot be trait objects, so an adapter implements [`TelemetryContext::start_span_dyn`], which takes a boxed
//!   callback, and callers use [`TelemetryContextExt::start_span`], which carries the callback's value and error
//!   through it. The callback returns `Result<T, E>`: an `Err` is what TypeScript throws, and `E:` [`AsSpanError`]
//!   says what an adapter records of it (`error instanceof Error ? { name, message } : undefined`).
//! - Adapters find their own contexts (TypeScript's `WeakMap` from context objects to identities) by downcasting:
//!   every context is `Any`, so `&dyn TelemetryContext` upcasts to `&dyn Any`.
//! - TypeScript checks span names, attribute names and attribute values against a schema at compile time
//!   (`InferStartAttributes`, `SchemaTelemetrySpan`, `TypedSpanStarter`'s overloads, `UniqueTelemetrySchemas`). These
//!   are types only, with no runtime behaviour; Rust takes names and attributes as values and checks nothing, as
//!   upstream does at runtime. [`SchemaTelemetrySpan`] is [`TelemetrySpan`].
//! - Spans and contexts are `Send + Sync` and callback futures `Send`, so spans can cross tokio tasks and threads.
//! - `TelemetrySpan::add_event` returns the adapter's throw as `Err`, so callers that catch it upstream (Durable's
//!   reports and commit events) handle it as their `catch` does.
//! - [`TelemetryStore`]'s queries return `Result<_, AbortReason>`: `Err` is the value a store's promise rejects with,
//!   such as the `SyntaxError` of a cursor that is not JSON.

pub mod memory;
pub mod metrics;
pub mod noop;
pub mod render;
pub mod testing;

use std::any::Any;
use std::future::Future;
use std::sync::Arc;

use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::metrics::{MetricKind, TelemetryMetricDefinition, TelemetryMetrics};

/// A span, event, link or measurement attribute value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AttributeValue {
    String(String),
    Number(f64),
    Boolean(bool),
    StringArray(Vec<String>),
    NumberArray(Vec<f64>),
    BooleanArray(Vec<bool>),
}

impl From<&str> for AttributeValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<String> for AttributeValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<f64> for AttributeValue {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl From<i32> for AttributeValue {
    fn from(value: i32) -> Self {
        Self::Number(f64::from(value))
    }
}

impl From<u32> for AttributeValue {
    fn from(value: u32) -> Self {
        Self::Number(f64::from(value))
    }
}

impl From<bool> for AttributeValue {
    fn from(value: bool) -> Self {
        Self::Boolean(value)
    }
}

impl From<Vec<String>> for AttributeValue {
    fn from(value: Vec<String>) -> Self {
        Self::StringArray(value)
    }
}

impl From<Vec<&str>> for AttributeValue {
    fn from(value: Vec<&str>) -> Self {
        Self::StringArray(value.into_iter().map(str::to_owned).collect())
    }
}

impl From<Vec<f64>> for AttributeValue {
    fn from(value: Vec<f64>) -> Self {
        Self::NumberArray(value)
    }
}

impl From<Vec<bool>> for AttributeValue {
    fn from(value: Vec<bool>) -> Self {
        Self::BooleanArray(value)
    }
}

/// Attributes by name, in insertion order as a JavaScript object keeps them. TypeScript allows `undefined` values,
/// which every adapter drops; Rust leaves the key out instead.
pub type SpanAttributes = IndexMap<String, AttributeValue>;

/// Opaque, JSON-serializable adapter-owned propagation data.
pub type TelemetryCarrier = IndexMap<String, String>;

/// Optional transport capability implemented by the application's telemetry adapter.
pub trait TelemetryPropagation: Send + Sync {
    fn inject(&self, context: &dyn TelemetryContext) -> Option<TelemetryCarrier>;
    /// Absent or unknown carriers use the root; recognized identifiers are opaque strings.
    fn extract(&self, carrier: Option<&TelemetryCarrier>) -> Arc<dyn TelemetryContext>;
}

#[derive(Clone)]
pub struct SpanLink {
    pub context: Arc<dyn TelemetryContext>,
    pub attributes: Option<SpanAttributes>,
}

impl SpanLink {
    pub fn new(context: Arc<dyn TelemetryContext>) -> Self {
        Self {
            context,
            attributes: None,
        }
    }
}

#[derive(Clone, Default)]
pub struct SpanOptions {
    pub name: String,
    pub attributes: Option<SpanAttributes>,
    pub links: Vec<SpanLink>,
}

impl SpanOptions {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            attributes: None,
            links: Vec::new(),
        }
    }
}

/// The name and message of a span's error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanError {
    pub name: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum SpanStatus {
    Ok,
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<SpanError>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSpanEvent {
    pub name: String,
    pub time_ms: f64,
    pub attributes: SpanAttributes,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSpanLink {
    pub trace_id: String,
    pub span_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attributes: Option<SpanAttributes>,
}

/// A settled span snapshot, independent of the recording adapter. Times are milliseconds at microsecond resolution;
/// event times are relative to span start.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSpan {
    pub id: String,
    pub trace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    pub name: String,
    /// Wall-clock milliseconds since the epoch (`telemetry_now`).
    pub started_ms: f64,
    pub ended_ms: f64,
    pub attributes: SpanAttributes,
    pub events: Vec<StoredSpanEvent>,
    pub links: Vec<StoredSpanLink>,
    pub status: SpanStatus,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredTrace {
    pub trace_id: String,
    pub spans: Vec<StoredSpan>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TraceQuery {
    /// Name of the earliest stored span, with span ID breaking timestamp ties.
    pub name: Option<String>,
    /// All equalities must match one span; that span may be anywhere in the trace. Values are strings, numbers or
    /// booleans.
    pub attributes: Option<IndexMap<String, AttributeValue>>,
    /// Only traces with an error span when true; upstream's type allows only `true`.
    pub errors: bool,
    /// Inclusive bounds on the earliest stored span's start time.
    pub start_min: Option<f64>,
    pub start_max: Option<f64>,
    /// Positive page size; defaults to 20.
    pub limit: Option<usize>,
    /// Opaque continuation from the previous page; retain the same filters.
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricQuery {
    pub name: String,
    /// Inclusive bounds on interval start time.
    pub start_min: Option<f64>,
    pub start_max: Option<f64>,
    /// Values are strings, numbers or booleans.
    pub attributes: Option<IndexMap<String, AttributeValue>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredMetric {
    pub interval_ms: f64,
    pub name: String,
    pub kind: MetricKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    pub attributes: SpanAttributes,
    pub count: f64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

/// One page of `find_traces`: upstream's `{ traces, cursor? }`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FoundTraces {
    pub traces: Vec<StoredTrace>,
    pub cursor: Option<String>,
}

/// Read settled traces without depending on a storage backend.
pub trait TelemetryStore: Send + Sync {
    /// Upstream's query defaults to `{}`: pass `&TraceQuery::default()`.
    fn find_traces<'a>(
        &'a self,
        query: &'a TraceQuery,
    ) -> BoxFuture<'a, Result<FoundTraces, AbortReason>>;
    fn get_trace<'a>(
        &'a self,
        trace_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredTrace>, AbortReason>>;
    fn find_metrics<'a>(
        &'a self,
        query: &'a MetricQuery,
    ) -> BoxFuture<'a, Result<Vec<StoredMetric>, AbortReason>>;
}

/// A span callback's failure as an adapter sees it: the name and message of a JavaScript `Error`, or none for any
/// other thrown value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thrown {
    pub error: Option<SpanError>,
}

/// What an adapter records of a span callback's error: upstream's
/// `error instanceof Error ? { name: error.name, message: error.message } : undefined`.
pub trait AsSpanError {
    fn as_span_error(&self) -> Option<SpanError>;
}

impl AsSpanError for std::convert::Infallible {
    fn as_span_error(&self) -> Option<SpanError> {
        match *self {}
    }
}

impl AsSpanError for std::io::Error {
    fn as_span_error(&self) -> Option<SpanError> {
        Some(SpanError {
            name: "Error".to_owned(),
            message: self.to_string(),
        })
    }
}

impl AsSpanError for Box<dyn std::error::Error + Send + Sync> {
    fn as_span_error(&self) -> Option<SpanError> {
        Some(SpanError {
            name: "Error".to_owned(),
            message: self.to_string(),
        })
    }
}

impl<T: AsSpanError + ?Sized> AsSpanError for Arc<T> {
    fn as_span_error(&self) -> Option<SpanError> {
        (**self).as_span_error()
    }
}

/// The callback an adapter runs once with the span it starts. `Err` means the callback threw.
pub type SpanCallback<'a> =
    Box<dyn FnOnce(Arc<dyn TelemetrySpan>) -> BoxFuture<'a, Result<(), Thrown>> + Send + 'a>;

/// Adapter contract for trusted typed inputs; malformed input behavior is unspecified.
pub trait TelemetryContext: Any + Send + Sync {
    /// Adapter capabilities remain available on child spans and extracted parents.
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        None
    }
    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        None
    }
    /// Starts a span, runs `callback` once with it and settles the span when the callback's future ends. Callers use
    /// [`TelemetryContextExt::start_span`].
    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()>;
}

/// Upstream's generic `startSpan<T>`, for every context.
pub trait TelemetryContextExt: TelemetryContext {
    /// Runs `callback` in a new span and returns what it returns. An `Err` settles the span as an error (unless the
    /// callback set a status) and comes back unchanged.
    fn start_span<'a, T, E, F, Fut>(
        &'a self,
        options: SpanOptions,
        callback: F,
    ) -> impl Future<Output = Result<T, E>> + Send + 'a
    where
        F: FnOnce(Arc<dyn TelemetrySpan>) -> Fut + Send + 'a,
        Fut: Future<Output = Result<T, E>> + Send + 'a,
        T: Send + 'a,
        E: AsSpanError + Send + 'a,
    {
        async move {
            let mut result = None;
            let slot = &mut result;
            self.start_span_dyn(
                options,
                Box::new(move |span| {
                    Box::pin(async move {
                        let outcome = callback(span).await;
                        let thrown = outcome.as_ref().err().map(|error| Thrown {
                            error: error.as_span_error(),
                        });
                        *slot = Some(outcome);
                        thrown.map_or(Ok(()), Err)
                    })
                }),
            )
            .await;
            result.expect("a telemetry adapter runs the span callback once")
        }
    }
}

impl<C: TelemetryContext + ?Sized> TelemetryContextExt for C {}

pub trait TelemetrySpan: TelemetryContext {
    fn add_link(&self, link: &SpanLink);
    /// `Err` is the adapter's throw.
    fn add_event(&self, name: &str, attributes: Option<&SpanAttributes>)
    -> Result<(), AbortReason>;
    fn set_attributes(&self, attributes: &SpanAttributes);
    fn set_status(&self, status: &SpanStatus);
}

pub use crate::metrics::{
    HistogramOptions, InstrumentOptions, SchemaTelemetryCounter, SchemaTelemetryHistogram,
    TelemetryCounter, TelemetryHistogram, TelemetryMetricAttributeDefinition,
    TelemetryUpDownCounter, TypedTelemetryMetrics, create_typed_metrics,
};
pub use crate::noop::{NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, NOOP_TELEMETRY_PROPAGATION};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TelemetryAttributeType {
    #[serde(rename = "string")]
    String,
    #[serde(rename = "number")]
    Number,
    #[serde(rename = "boolean")]
    Boolean,
    #[serde(rename = "string[]")]
    StringArray,
    #[serde(rename = "number[]")]
    NumberArray,
    #[serde(rename = "boolean[]")]
    BooleanArray,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TelemetryAttributeCardinality {
    Low,
    High,
}

/// The `type`-tagged part of [`TelemetryAttributeDefinition`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TelemetryAttributeKind {
    #[serde(rename = "string")]
    String {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        values: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        examples: Option<Vec<String>>,
    },
    #[serde(rename = "number")]
    Number {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        values: Option<Vec<f64>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        examples: Option<Vec<f64>>,
    },
    #[serde(rename = "boolean")]
    Boolean {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        values: Option<Vec<bool>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        examples: Option<Vec<bool>>,
    },
    #[serde(rename = "string[]")]
    StringArray {
        #[serde(
            default,
            rename = "elementValues",
            skip_serializing_if = "Option::is_none"
        )]
        element_values: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        examples: Option<Vec<Vec<String>>>,
    },
    #[serde(rename = "number[]")]
    NumberArray {
        #[serde(
            default,
            rename = "elementValues",
            skip_serializing_if = "Option::is_none"
        )]
        element_values: Option<Vec<f64>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        examples: Option<Vec<Vec<f64>>>,
    },
    #[serde(rename = "boolean[]")]
    BooleanArray {
        #[serde(
            default,
            rename = "elementValues",
            skip_serializing_if = "Option::is_none"
        )]
        element_values: Option<Vec<bool>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        examples: Option<Vec<Vec<bool>>>,
    },
}

impl TelemetryAttributeKind {
    pub fn attribute_type(&self) -> TelemetryAttributeType {
        match self {
            Self::String { .. } => TelemetryAttributeType::String,
            Self::Number { .. } => TelemetryAttributeType::Number,
            Self::Boolean { .. } => TelemetryAttributeType::Boolean,
            Self::StringArray { .. } => TelemetryAttributeType::StringArray,
            Self::NumberArray { .. } => TelemetryAttributeType::NumberArray,
            Self::BooleanArray { .. } => TelemetryAttributeType::BooleanArray,
        }
    }
}

/// Upstream's `TelemetryAttributeMetadata & (one variant per attribute type)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TelemetryAttributeDefinition {
    #[serde(flatten)]
    pub kind: TelemetryAttributeKind,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sensitive: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cardinality: Option<TelemetryAttributeCardinality>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TelemetryStartAttributeDefinition {
    #[serde(flatten)]
    pub definition: TelemetryAttributeDefinition,
    pub required: bool,
}

pub type TelemetryEventAttributeDefinition = TelemetryStartAttributeDefinition;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TelemetryEventDefinition {
    pub description: String,
    pub attributes: IndexMap<String, TelemetryEventAttributeDefinition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TelemetryParentDefinition {
    Any,
    RootOrExternal,
    Spans { spans: Vec<String> },
}

/// A span's default status, always `"ok"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TelemetryDefaultStatus {
    Ok,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySpanStatusDefinition {
    pub default: TelemetryDefaultStatus,
    pub error_when: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySpanDefinition {
    pub description: String,
    pub parents: TelemetryParentDefinition,
    pub start_attributes: IndexMap<String, TelemetryStartAttributeDefinition>,
    pub end_attributes: IndexMap<String, TelemetryAttributeDefinition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events: Option<IndexMap<String, TelemetryEventDefinition>>,
    pub status: TelemetrySpanStatusDefinition,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TelemetrySchemaDefinition {
    pub version: u32,
    pub spans: IndexMap<String, TelemetrySpanDefinition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<IndexMap<String, TelemetryMetricDefinition>>,
}

/// Typed identity helper for serializable telemetry schema data.
pub fn define_telemetry_schema(schema: TelemetrySchemaDefinition) -> TelemetrySchemaDefinition {
    schema
}

/// A span typed by a schema. The schema's checks of event and end attributes are TypeScript types only.
pub type SchemaTelemetrySpan = dyn TelemetrySpan;

/// A span starter bound to one explicit parent context and one or more schemas.
#[derive(Clone)]
pub struct TypedSpanStarter {
    telemetry_context: Arc<dyn TelemetryContext>,
}

impl TypedSpanStarter {
    /// Starts span `name` with `attributes` under the bound parent. The callback gets the span and a starter bound to
    /// it for child spans.
    pub fn start_span<'a, T, E, F, Fut>(
        &'a self,
        name: &str,
        attributes: SpanAttributes,
        callback: F,
    ) -> impl Future<Output = Result<T, E>> + Send + 'a
    where
        F: FnOnce(Arc<SchemaTelemetrySpan>, TypedSpanStarter) -> Fut + Send + 'a,
        Fut: Future<Output = Result<T, E>> + Send + 'a,
        T: Send + 'a,
        E: AsSpanError + Send + 'a,
    {
        let options = SpanOptions {
            name: name.to_owned(),
            attributes: Some(attributes),
            links: Vec::new(),
        };
        self.telemetry_context.start_span(options, move |span| {
            let child = bind_typed_span_starter(span.clone());
            callback(span, child)
        })
    }
}

fn bind_typed_span_starter(telemetry_context: Arc<dyn TelemetryContext>) -> TypedSpanStarter {
    TypedSpanStarter { telemetry_context }
}

/// Bind an explicit parent context to the combined span vocabulary of one or more schemas.
/// Schema values are used only for type inference; no runtime schema validation is performed.
pub fn create_typed_span_starter(
    telemetry_context: Arc<dyn TelemetryContext>,
    _schemas: &[&TelemetrySchemaDefinition],
) -> TypedSpanStarter {
    bind_typed_span_starter(telemetry_context)
}

pub use crate::memory::{
    InMemoryTelemetryContext, RecordedTelemetryEvent, RecordedTelemetryLink,
    RecordedTelemetryMeasurement, RecordedTelemetrySpan, telemetry_now,
};
