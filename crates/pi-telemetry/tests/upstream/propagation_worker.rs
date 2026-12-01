//! Port of packages/telemetry/test/propagation-worker.ts at upstream 0b251093e.
//!
//! Upstream runs this file as a Node process with the carrier as its argument and reads the recorded spans from its
//! standard output. Rust runs the test binary itself with only [`propagation_worker`] selected: the carrier comes in
//! the `PI_TELEMETRY_PROPAGATION_CARRIER` environment variable and the spans go to the file
//! `PI_TELEMETRY_PROPAGATION_OUTPUT` names, since the test harness writes its own lines to standard output. Without
//! the variables the test does nothing.

use std::convert::Infallible;

use pi_telemetry::{
    InMemoryTelemetryContext, SpanOptions, TelemetryCarrier, TelemetryContextExt,
    TelemetryPropagation,
};

pub const CARRIER_VARIABLE: &str = "PI_TELEMETRY_PROPAGATION_CARRIER";
pub const OUTPUT_VARIABLE: &str = "PI_TELEMETRY_PROPAGATION_OUTPUT";

/// The worker's program: continues the carrier's span in a fresh recorder and returns the recorded spans as JSON.
pub async fn run(carrier: &str) -> String {
    let telemetry = InMemoryTelemetryContext::new();
    let carrier: TelemetryCarrier = serde_json::from_str(carrier).expect("a carrier");
    telemetry
        .extract(Some(&carrier))
        .start_span(SpanOptions::new("remote"), |_| async {
            Ok::<_, Infallible>(())
        })
        .await
        .unwrap();
    pi_js::to_string(&telemetry.get_spans()).expect("spans serialize")
}

#[tokio::test]
async fn propagation_worker() {
    let (Ok(carrier), Ok(output)) = (
        std::env::var(CARRIER_VARIABLE),
        std::env::var(OUTPUT_VARIABLE),
    ) else {
        return;
    };
    std::fs::write(output, run(&carrier).await).expect("the worker writes its output");
}
