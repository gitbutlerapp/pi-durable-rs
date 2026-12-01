//! Port of packages/durable/src/testing/types.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Assertions compare JSON: `unknown` values are `serde_json::Value`, which callers make from records with
//!   `serde_json::to_value`, so `undefined` is JSON `null`. `ok` takes the truth value the caller computed.
//! - `rejects` takes the operation as a boxed future whose value the caller dropped.
//! - Interfaces whose members are functions (`run`, providers, `use`) are boxed closures. A case's `run` and a
//!   provider's `use` resolve to a `Result`, so a storage or environment error fails the case as a rejection does
//!   upstream; assertions panic, as `assert!` does in Rust tests.
//! - `EnvConformanceAssertions` is the same trait object as `StorageConformanceAssertions`.

use std::sync::Arc;

use async_trait::async_trait;
use chord::json::JsonValue;
use futures::future::BoxFuture;
use pi_js::AbortReason;

use crate::env::ExecutionEnv;
use crate::types::Storage;

#[async_trait]
pub trait StorageConformanceAssertions: Send + Sync {
    fn ok(&self, value: bool, message: Option<&str>);
    fn strict_equal(&self, actual: &JsonValue, expected: &JsonValue);
    fn deep_equal(&self, actual: &JsonValue, expected: &JsonValue);
    fn partial_deep_equal(&self, actual: &JsonValue, expected: &JsonValue);
    fn greater_than(&self, actual: f64, expected: f64);
    async fn rejects(
        &self,
        operation: BoxFuture<'_, Result<(), AbortReason>>,
        message_includes: &str,
    );
}

/// What a case does with the storage a provider gives it.
pub type StorageUse =
    Box<dyn FnOnce(Arc<dyn Storage>) -> BoxFuture<'static, Result<(), AbortReason>> + Send>;

/// Calls `use` once with a storage, then cleans up.
pub type StorageConformanceProvider =
    Arc<dyn Fn(StorageUse) -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync>;

#[derive(Clone)]
pub struct StorageConformanceOptions {
    pub assertions: Arc<dyn StorageConformanceAssertions>,
    pub with_storage: StorageConformanceProvider,
}

/// A conformance case's body: `run()`.
pub type ConformanceRun =
    Arc<dyn Fn() -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync>;

#[derive(Clone)]
pub struct StorageConformanceCase {
    pub name: String,
    pub run: ConformanceRun,
}

pub type EnvConformanceAssertions = dyn StorageConformanceAssertions;

/// What a case does with the environment a provider gives it.
pub type EnvUse =
    Box<dyn FnOnce(Arc<dyn ExecutionEnv>) -> BoxFuture<'static, Result<(), AbortReason>> + Send>;

/// Calls `use` once with an environment whose `cwd` is a fresh, empty, writable directory, then cleans up.
pub type EnvConformanceProvider =
    Arc<dyn Fn(EnvUse) -> BoxFuture<'static, Result<(), AbortReason>> + Send + Sync>;

#[derive(Clone)]
pub struct EnvConformanceOptions {
    pub assertions: Arc<EnvConformanceAssertions>,
    pub with_env: EnvConformanceProvider,
    /// Program and flag that run a POSIX shell script from the next argument; default `["sh", "-c"]`.
    pub shell: Option<Vec<String>>,
    /// Whether the shell's `ln -s` creates symbolic links; default true.
    pub symlinks: Option<bool>,
    /// Whether the environment implements the optional `listFiles`, which the suite then checks; default false.
    pub list_files: Option<bool>,
}

#[derive(Clone)]
pub struct EnvConformanceCase {
    pub name: String,
    /// Cases that wait for an environment's watch latency need longer than a test runner's default timeout.
    pub timeout_ms: Option<f64>,
    pub run: ConformanceRun,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryStorage;
    use chord::context::BACKGROUND_CONTEXT;
    use futures::FutureExt;

    #[tokio::test]
    async fn a_provider_hands_its_storage_to_the_case() {
        let provider: StorageConformanceProvider =
            Arc::new(|use_storage: StorageUse| use_storage(Arc::new(MemoryStorage::new())));
        let case = StorageConformanceCase {
            name: "mints".to_owned(),
            run: Arc::new(move || {
                let provider = Arc::clone(&provider);
                async move {
                    provider(Box::new(|storage| {
                        async move {
                            let first = storage.mint_id().await?;
                            let second = storage.mint_id().await?;
                            assert!(second > first);
                            storage.close(&BACKGROUND_CONTEXT).await
                        }
                        .boxed()
                    }))
                    .await
                }
                .boxed()
            }),
        };
        assert_eq!(case.name, "mints");
        (case.run)().await.unwrap();
    }
}
