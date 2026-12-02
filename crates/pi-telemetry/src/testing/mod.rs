//! Port of packages/telemetry/src/testing/index.ts at upstream 0b251093e.

pub mod conformance;
pub mod types;

pub use conformance::create_telemetry_adapter_conformance;
pub use types::{
    TelemetryAdapterConformanceCase, TelemetryAdapterFixture, TelemetryAdapterFixtureFactory,
};
