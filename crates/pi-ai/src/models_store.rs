//! Port of packages/ai/src/models-store.ts at upstream 0b251093e.
//!
//! Deviations:
//! - A rejected promise is a `ModelsStoreError`: the signal's abort reason (`throwIfAborted`), or the error of a
//!   store that keeps entries elsewhere.
//! - `structuredClone` is `Clone`: entries are plain data.
//! - Reading an entry from JSON drops models of types this version does not know (`withKnownModelTypes` of
//!   models.ts), since `AnyModel` cannot hold them.

use std::collections::HashMap;
use std::error::Error;

use async_trait::async_trait;
use parking_lot::Mutex;
use pi_js::abort::{AbortReason, AbortSignal};
use serde::{Deserialize, Serialize};

use crate::types::AnyModel;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsStoreEntry {
    /// Persisted models of every type. Reading drops models of types this version does not know
    /// (`withKnownModelTypes` in models.ts).
    #[serde(deserialize_with = "crate::models::deserialize_known_models")]
    pub models: Vec<AnyModel>,
    /// Unix timestamp from the remote catalog's Last-Modified header.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<f64>,
    /// Unix timestamp of the last completed remote check.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checked_at: Option<f64>,
    /// Opaque validator from the remote catalog's ETag header, stored verbatim
    /// (quotes included) and echoed back as If-None-Match.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ModelsStoreOperationOptions {
    pub signal: Option<AbortSignal>,
}

/// Why a models store operation failed.
#[derive(Debug, thiserror::Error)]
pub enum ModelsStoreError {
    /// The operation's signal was aborted.
    #[error("{0}")]
    Aborted(AbortReason),
    /// The store could not read or write its entries.
    #[error(transparent)]
    Store(Box<dyn Error + Send + Sync>),
}

impl From<AbortReason> for ModelsStoreError {
    fn from(reason: AbortReason) -> Self {
        Self::Aborted(reason)
    }
}

/// Persistent model catalogs keyed by provider ID.
#[async_trait]
pub trait ModelsStore: Send + Sync {
    async fn read(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<Option<ModelsStoreEntry>, ModelsStoreError>;
    async fn write(
        &self,
        provider_id: &str,
        entry: &ModelsStoreEntry,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError>;
    async fn delete(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError>;
}

fn throw_if_aborted(options: Option<&ModelsStoreOperationOptions>) -> Result<(), ModelsStoreError> {
    if let Some(signal) = options.and_then(|options| options.signal.as_ref()) {
        signal.throw_if_aborted()?;
    }
    Ok(())
}

#[derive(Debug, Default)]
pub struct InMemoryModelsStore {
    entries: Mutex<HashMap<String, ModelsStoreEntry>>,
}

impl InMemoryModelsStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ModelsStore for InMemoryModelsStore {
    async fn read(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<Option<ModelsStoreEntry>, ModelsStoreError> {
        throw_if_aborted(options)?;
        Ok(self.entries.lock().get(provider_id).cloned())
    }

    async fn write(
        &self,
        provider_id: &str,
        entry: &ModelsStoreEntry,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        throw_if_aborted(options)?;
        self.entries
            .lock()
            .insert(provider_id.to_owned(), entry.clone());
        Ok(())
    }

    async fn delete(
        &self,
        provider_id: &str,
        options: Option<&ModelsStoreOperationOptions>,
    ) -> Result<(), ModelsStoreError> {
        throw_if_aborted(options)?;
        self.entries.lock().remove(provider_id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_js::abort::AbortController;

    #[tokio::test]
    async fn keeps_copies_and_honours_the_signal() {
        let store = InMemoryModelsStore::new();
        let mut entry = ModelsStoreEntry {
            etag: Some("\"v1\"".to_owned()),
            ..Default::default()
        };
        store.write("p", &entry, None).await.unwrap();
        entry.etag = None;
        let read = store.read("p", None).await.unwrap().unwrap();
        assert_eq!(read.etag.as_deref(), Some("\"v1\""));
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            serde_json::json!({ "models": [], "etag": "\"v1\"" })
        );

        let controller = AbortController::new();
        controller.abort(None);
        let options = ModelsStoreOperationOptions {
            signal: Some(controller.signal().clone()),
        };
        assert!(matches!(
            store.delete("p", Some(&options)).await,
            Err(ModelsStoreError::Aborted(_))
        ));
        store.delete("p", None).await.unwrap();
        assert_eq!(store.read("p", None).await.unwrap(), None);
    }
}
