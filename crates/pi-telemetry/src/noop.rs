//! Port of packages/telemetry/src/noop.ts at upstream 0b251093e.
//!
//! The shared values are `LazyLock` statics of `Arc`s, so callers can compare them with `Arc::ptr_eq` as TypeScript
//! compares the frozen objects with `===`. `Object.freeze` has no Rust counterpart: the values have no state.

use std::sync::{Arc, LazyLock};

use futures::future::BoxFuture;
use pi_js::AbortReason;

use crate::metrics::{
    HistogramOptions, InstrumentOptions, TelemetryCounter, TelemetryHistogram, TelemetryMetrics,
    TelemetryUpDownCounter,
};
use crate::{
    SpanAttributes, SpanCallback, SpanLink, SpanOptions, SpanStatus, TelemetryCarrier,
    TelemetryContext, TelemetryPropagation, TelemetrySpan,
};

/// Runs the callback with the shared span. Its future adds no wait of its own, so a callback that does not wait
/// finishes on the first poll, as upstream admits callbacks synchronously.
fn start_noop_span<'a>(_options: SpanOptions, callback: SpanCallback<'a>) -> BoxFuture<'a, ()> {
    let future = callback(NOOP_TELEMETRY_CONTEXT.clone());
    Box::pin(async move {
        // The span records nothing, so the callback's failure is only its caller's.
        let _ = future.await;
    })
}

struct NoopCounter;

impl TelemetryCounter for NoopCounter {
    fn add(&self, _value: f64, _attributes: Option<&SpanAttributes>) -> Result<(), AbortReason> {
        Ok(())
    }
}

struct NoopUpDownCounter;

impl TelemetryUpDownCounter for NoopUpDownCounter {
    fn add(&self, _value: f64, _attributes: Option<&SpanAttributes>) -> Result<(), AbortReason> {
        Ok(())
    }
}

struct NoopHistogram;

impl TelemetryHistogram for NoopHistogram {
    fn record(
        &self,
        _value: f64,
        _attributes: Option<&SpanAttributes>,
        _context: Option<&dyn TelemetryContext>,
    ) -> Result<(), AbortReason> {
        Ok(())
    }
}

static NOOP_COUNTER: LazyLock<Arc<dyn TelemetryCounter>> = LazyLock::new(|| Arc::new(NoopCounter));
static NOOP_UP_DOWN_COUNTER: LazyLock<Arc<dyn TelemetryUpDownCounter>> =
    LazyLock::new(|| Arc::new(NoopUpDownCounter));
static NOOP_HISTOGRAM: LazyLock<Arc<dyn TelemetryHistogram>> =
    LazyLock::new(|| Arc::new(NoopHistogram));

struct NoopTelemetryMetrics;

impl TelemetryMetrics for NoopTelemetryMetrics {
    fn counter(
        &self,
        _name: &str,
        _options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryCounter> {
        NOOP_COUNTER.clone()
    }

    fn up_down_counter(
        &self,
        _name: &str,
        _options: Option<&InstrumentOptions>,
    ) -> Arc<dyn TelemetryUpDownCounter> {
        NOOP_UP_DOWN_COUNTER.clone()
    }

    fn histogram(
        &self,
        _name: &str,
        _options: Option<&HistogramOptions>,
    ) -> Arc<dyn TelemetryHistogram> {
        NOOP_HISTOGRAM.clone()
    }
}

/// Shared instruments that never inspect or retain metadata, measurements, or contexts.
pub static NOOP_TELEMETRY_METRICS: LazyLock<Arc<dyn TelemetryMetrics>> =
    LazyLock::new(|| Arc::new(NoopTelemetryMetrics));

struct NoopTelemetryPropagation;

impl TelemetryPropagation for NoopTelemetryPropagation {
    fn inject(&self, _context: &dyn TelemetryContext) -> Option<TelemetryCarrier> {
        None
    }

    fn extract(&self, _carrier: Option<&TelemetryCarrier>) -> Arc<dyn TelemetryContext> {
        NOOP_TELEMETRY_CONTEXT.clone()
    }
}

/// Shared propagation capability that neither inspects nor retains its inputs.
pub static NOOP_TELEMETRY_PROPAGATION: LazyLock<Arc<dyn TelemetryPropagation>> =
    LazyLock::new(|| Arc::new(NoopTelemetryPropagation));

struct NoopTelemetrySpan;

impl TelemetryContext for NoopTelemetrySpan {
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        Some(NOOP_TELEMETRY_METRICS.clone())
    }

    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        Some(NOOP_TELEMETRY_PROPAGATION.clone())
    }

    fn start_span_dyn<'a>(
        &'a self,
        options: SpanOptions,
        callback: SpanCallback<'a>,
    ) -> BoxFuture<'a, ()> {
        start_noop_span(options, callback)
    }
}

impl TelemetrySpan for NoopTelemetrySpan {
    fn add_link(&self, _link: &SpanLink) {}
    fn add_event(
        &self,
        _name: &str,
        _attributes: Option<&SpanAttributes>,
    ) -> Result<(), AbortReason> {
        Ok(())
    }
    fn set_attributes(&self, _attributes: &SpanAttributes) {}
    fn set_status(&self, _status: &SpanStatus) {}
}

/// Shared telemetry context used when an application does not provide one.
pub static NOOP_TELEMETRY_CONTEXT: LazyLock<Arc<dyn TelemetrySpan>> =
    LazyLock::new(|| Arc::new(NoopTelemetrySpan));
