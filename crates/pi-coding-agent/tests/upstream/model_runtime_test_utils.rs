//! Port of packages/coding-agent/test/model-runtime-test-utils.ts at upstream 0b251093e.
//!
//! Not ported: `ModelRegistry`, `wrap` and `getModelRuntime`: src/core/model-registry.ts is out of scope (PLAN.md
//! section 2, "Modules of pi-coding-agent"). The helpers return the `ModelRuntime` that upstream wraps in a
//! `ModelRegistry`, so `getModelRuntime(registry)` is the returned runtime itself.

use std::sync::Arc;

use pi_ai::auth::types::{AuthError, CredentialStore};
use pi_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};
use pi_coding_agent::core::models_store::InMemoryCodingAgentModelsStore;

/// Load optional models.json configuration without introducing file-backed catalog locks into unit tests.
pub async fn create_model_registry(
    credentials: Arc<dyn CredentialStore>,
    models_path: Option<String>,
) -> Result<ModelRuntime, AuthError> {
    ModelRuntime::create(CreateModelRuntimeOptions {
        credentials: Some(credentials),
        // `modelsPath` undefined is the agent dir's models.json, as upstream passes it through.
        models_path: models_path.map(Some),
        models_store: Some(Arc::new(InMemoryCodingAgentModelsStore::new())),
        allow_model_network: Some(false),
        ..CreateModelRuntimeOptions::default()
    })
    .await
}

pub async fn create_in_memory_model_registry(
    credentials: Arc<dyn CredentialStore>,
) -> Result<ModelRuntime, AuthError> {
    ModelRuntime::create(CreateModelRuntimeOptions {
        credentials: Some(credentials),
        models_path: Some(None),
        allow_model_network: Some(false),
        ..CreateModelRuntimeOptions::default()
    })
    .await
}
