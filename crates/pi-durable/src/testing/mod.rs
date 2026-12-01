//! Port of packages/durable/src/testing/index.ts at upstream 0b251093e.
//!
//! Not ported: the `storage-benchmark.ts` exports (`STORAGE_MEMORY_SCALES`, `STORAGE_READ_BENCHMARKS`,
//! `STORAGE_WRITE_BENCHMARKS`, `StorageBenchmarkDataset`, `StorageBenchmarkScale`, `StorageReadBenchmark`,
//! `StorageWriteBenchmark`, `seedStorageBenchmark`, `seedStorageWriteBenchmark`, `storageBenchmarkPrimaryRecordCount`,
//! `TIMING_SCALE`): the benchmark file is out of the port's scope (`sync/paths.toml`).

pub mod assertions;
pub mod commit_writes;
pub mod env_conformance;
pub mod runner;
pub mod storage_conformance;
pub mod types;

pub use assertions::{ExpectLike, create_expect_assertions};
pub use commit_writes::commit_writes;
pub use env_conformance::create_env_conformance;
pub use runner::{
    StorageConformanceRunner, register_env_conformance, register_storage_conformance,
};
pub use storage_conformance::create_storage_conformance;
pub use types::{
    EnvConformanceAssertions, EnvConformanceCase, EnvConformanceOptions, EnvConformanceProvider,
    StorageConformanceAssertions, StorageConformanceCase, StorageConformanceOptions,
    StorageConformanceProvider,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryStorage;
    use crate::types::{ConversationRecord, ROOT_CONVERSATION_ID, Seq, StorageWrite};
    use chord::context::BACKGROUND_CONTEXT;

    #[tokio::test]
    async fn the_index_exports_the_helpers() {
        let storage = MemoryStorage::new();
        let root = StorageWrite::Conversation {
            value: ConversationRecord {
                id: ROOT_CONVERSATION_ID,
                parent: None,
                owner: None,
            },
        };
        assert_eq!(
            commit_writes(&storage, vec![root], &BACKGROUND_CONTEXT)
                .await
                .unwrap(),
            Seq(1)
        );
        let assertions = create_expect_assertions(std::sync::Arc::new(assertions::AssertExpect));
        assertions.ok(true, None);
    }
}
