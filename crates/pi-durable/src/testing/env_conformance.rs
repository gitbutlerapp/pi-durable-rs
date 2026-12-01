//! Port of packages/durable/src/testing/env-conformance.ts at upstream 0b251093e. Task durable-env-node-tests: replace this stub.

use crate::testing::types::{EnvConformanceCase, EnvConformanceOptions};

// early: needed by durable-storage-memory. The signature `testing/runner.rs` calls; durable-env-node-tests ports the
// suite.
/// The runner-independent `ExecutionEnv` conformance cases.
pub fn create_env_conformance(_options: EnvConformanceOptions) -> Vec<EnvConformanceCase> {
    unimplemented!("the env conformance suite is ported by task durable-env-node-tests")
}
