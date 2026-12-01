//! Port of packages/durable/src/testing/storage-conformance.ts at upstream 0b251093e. Task durable-storage-conformance: replace this stub.

use crate::testing::types::{StorageConformanceCase, StorageConformanceOptions};

// early: needed by durable-storage-memory. The signature `testing/runner.rs` calls; durable-storage-conformance ports
// the suite.
/// The runner-independent storage conformance cases.
pub fn create_storage_conformance(
    _options: StorageConformanceOptions,
) -> Vec<StorageConformanceCase> {
    unimplemented!("the storage conformance suite is ported by task durable-storage-conformance")
}
