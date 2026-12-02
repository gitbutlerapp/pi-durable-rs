//! Port of packages/telemetry/src/metrics.ts at upstream 0b251093e.
//!
//! Deviations from upstream: the TypeScript types that restrict instrument names to a schema's metrics of one kind
//! and measurement attributes to its attribute definitions (`MetricNames`, `MeasurementArguments`,
//! `DuplicateMetricNames`) check nothing at runtime, so Rust takes names and attributes as values.
//! `TelemetryMetricAttributeDefinition` cannot restrict `cardinality` to `"low"` in its type. An instrument's `add` and
//! `record` return the adapter's throw as `Err`.

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::{
    SpanAttributes, TelemetryContext, TelemetrySchemaDefinition, TelemetryStartAttributeDefinition,
};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InstrumentOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
}

/// Upstream's `HistogramOptions extends InstrumentOptions`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HistogramOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Bucket hints; callers supply finite, strictly increasing values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundaries: Option<Vec<f64>>,
}

impl From<&InstrumentOptions> for HistogramOptions {
    fn from(options: &InstrumentOptions) -> Self {
        Self {
            description: options.description.clone(),
            unit: options.unit.clone(),
            boundaries: None,
        }
    }
}

/// `Err` is the adapter's throw.
pub trait TelemetryCounter: Send + Sync {
    fn add(&self, value: f64, attributes: Option<&SpanAttributes>) -> Result<(), AbortReason>;
}

/// `Err` is the adapter's throw.
pub trait TelemetryUpDownCounter: Send + Sync {
    fn add(&self, value: f64, attributes: Option<&SpanAttributes>) -> Result<(), AbortReason>;
}

/// `Err` is the adapter's throw.
pub trait TelemetryHistogram: Send + Sync {
    fn record(
        &self,
        value: f64,
        attributes: Option<&SpanAttributes>,
        context: Option<&dyn TelemetryContext>,
    ) -> Result<(), AbortReason>;
}

/// Optional adapter capability with synchronous factories and recording methods.
/// Typed inputs are trusted; callers supply finite measurements and nonnegative counter increments.
/// Malformed input behavior is unspecified.
pub trait TelemetryMetrics: Send + Sync {
    fn counter(&self, name: &str, options: Option<&InstrumentOptions>)
    -> Arc<dyn TelemetryCounter>;
    fn up_down_counter(
        &self,
        name: &str,
        options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryUpDownCounter>;
    fn histogram(
        &self,
        name: &str,
        options: Option<&HistogramOptions>,
    ) -> Arc<dyn TelemetryHistogram>;
}

pub type TelemetryMetricAttributeDefinition = TelemetryStartAttributeDefinition;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MetricKind {
    Counter,
    UpDownCounter,
    Histogram,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TelemetryMetricDefinition {
    pub kind: MetricKind,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Only histograms have boundaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundaries: Option<Vec<f64>>,
    pub attributes: IndexMap<String, TelemetryMetricAttributeDefinition>,
}

impl TelemetryMetricDefinition {
    /// The definition as instrument options, as TypeScript passes the definition object itself.
    fn instrument_options(&self) -> InstrumentOptions {
        InstrumentOptions {
            description: Some(self.description.clone()),
            unit: self.unit.clone(),
        }
    }

    fn histogram_options(&self) -> HistogramOptions {
        HistogramOptions {
            description: Some(self.description.clone()),
            unit: self.unit.clone(),
            boundaries: self.boundaries.clone(),
        }
    }
}

/// A counter or up-down counter bound to a schema's metric definition.
pub type SchemaTelemetryCounter = dyn TelemetryCounter;

/// A histogram bound to a schema's metric definition.
pub type SchemaTelemetryHistogram = dyn TelemetryHistogram;

/// Instruments bound to the metric definitions of one or more schemas.
pub struct TypedTelemetryMetrics {
    metrics: Arc<dyn TelemetryMetrics>,
    definitions: HashMap<String, TelemetryMetricDefinition>,
}

impl TypedTelemetryMetrics {
    pub fn counter(&self, name: &str) -> Arc<SchemaTelemetryCounter> {
        let options = self
            .definitions
            .get(name)
            .map(TelemetryMetricDefinition::instrument_options);
        self.metrics.counter(name, options.as_ref())
    }

    pub fn up_down_counter(&self, name: &str) -> Arc<dyn TelemetryUpDownCounter> {
        let options = self
            .definitions
            .get(name)
            .map(TelemetryMetricDefinition::instrument_options);
        self.metrics.up_down_counter(name, options.as_ref())
    }

    pub fn histogram(&self, name: &str) -> Arc<SchemaTelemetryHistogram> {
        let options = self
            .definitions
            .get(name)
            .map(TelemetryMetricDefinition::histogram_options);
        self.metrics.histogram(name, options.as_ref())
    }
}

/// Bind instrument names, kinds, metadata, and exact measurement attributes to one or more schemas.
pub fn create_typed_metrics(
    metrics: Arc<dyn TelemetryMetrics>,
    schemas: &[&TelemetrySchemaDefinition],
) -> TypedTelemetryMetrics {
    let mut definitions = HashMap::new();
    for schema in schemas {
        for (name, definition) in schema.metrics.iter().flatten() {
            definitions.insert(name.clone(), definition.clone());
        }
    }
    TypedTelemetryMetrics {
        metrics,
        definitions,
    }
}
