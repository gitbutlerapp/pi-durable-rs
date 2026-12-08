//! The helpers return a `ModelRuntime`. There is no `ModelRegistry` around it, so `getModelRuntime(registry)` is the
//! returned runtime itself.

use std::sync::Arc;

use pi_durable_rs_ai::auth::types::{AuthError, CredentialStore};
use pi_durable_rs_coding_agent::core::model_runtime::{CreateModelRuntimeOptions, ModelRuntime};
use pi_durable_rs_coding_agent::core::models_store::InMemoryCodingAgentModelsStore;

/// Load optional models.json configuration without introducing file-backed catalog locks into unit tests.
pub async fn create_model_registry(
    credentials: Arc<dyn CredentialStore>,
    models_path: Option<String>,
) -> Result<ModelRuntime, AuthError> {
    ModelRuntime::create(CreateModelRuntimeOptions {
        credentials: Some(credentials),
        // `modelsPath` undefined is the agent dir's models.json.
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
