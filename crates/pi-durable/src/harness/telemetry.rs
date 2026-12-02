//! Port of packages/durable/src/harness/telemetry.ts at upstream 0b251093e. Task durable-harness-docs: replace this stub.

// skeleton: filled by durable-harness-docs
#![allow(unused_variables)]

use std::sync::LazyLock;

use pi_telemetry::TelemetrySchemaDefinition;

/// Durable's content-free span, event, and metric vocabulary. IDs address durable records, never content.
pub static DURABLE_TELEMETRY_SCHEMA: LazyLock<TelemetrySchemaDefinition> =
    LazyLock::new(|| todo!());
