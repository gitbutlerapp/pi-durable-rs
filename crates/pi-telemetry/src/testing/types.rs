//! Port of packages/telemetry/src/testing/types.ts at upstream 0b251093e.
//!
//! Deviations from upstream: the fixture is a trait, its optional `propagation`, `metrics` and `getMetrics` are
//! methods that return `None` by default, and `[Symbol.asyncDispose]` is [`TelemetryAdapterFixture::async_dispose`],
//! which a case awaits when it ends, as `await using` does. A case's `run` is a method over a boxed closure.

use std::sync::Arc;

use futures::future::BoxFuture;

use crate::memory::{RecordedTelemetryMeasurement, RecordedTelemetrySpan};
use crate::metrics::TelemetryMetrics;
use crate::{TelemetryContext, TelemetryPropagation};

/// A fresh adapter instance and normalized snapshot reader owned by one conformance case.
pub trait TelemetryAdapterFixture: Send + Sync {
    fn context(&self) -> Arc<dyn TelemetryContext>;
    fn propagation(&self) -> Option<Arc<dyn TelemetryPropagation>> {
        None
    }
    fn metrics(&self) -> Option<Arc<dyn TelemetryMetrics>> {
        None
    }
    fn get_metrics(&self) -> Option<BoxFuture<'_, Vec<RecordedTelemetryMeasurement>>> {
        None
    }
    fn get_spans(&self) -> BoxFuture<'_, Vec<RecordedTelemetrySpan>>;
    /// `[Symbol.asyncDispose]`.
    fn async_dispose(&self) -> BoxFuture<'_, ()>;
}

/// Creates an isolated adapter fixture for one conformance case.
pub type TelemetryAdapterFixtureFactory =
    Arc<dyn Fn() -> BoxFuture<'static, Arc<dyn TelemetryAdapterFixture>> + Send + Sync>;

/// A runner-independent conformance case that can be registered with any test framework.
pub struct TelemetryAdapterConformanceCase {
    pub group: String,
    pub name: String,
    pub(crate) runner: Box<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
}

impl TelemetryAdapterConformanceCase {
    pub fn run(&self) -> BoxFuture<'static, ()> {
        (self.runner)()
    }
}
