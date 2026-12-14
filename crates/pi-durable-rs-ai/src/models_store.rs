//! - A failed store call returns a `ModelsStoreError`: the signal's abort reason, or the error of a store that keeps
//!   entries elsewhere.
//! - Reading an entry from JSON drops models of types this version does not know, since `AnyModel` cannot hold them,
//!   and leaves out of `models` a model of a known type that `AnyModel` cannot hold. The entry keeps the JSON it was
//!   read from ([`EntryJson`]) and writes it back, so stored entries keep their key order and their models' fields.

use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use pi_durable_rs_js::abort::{AbortReason, AbortSignal};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{AnyModel, JsonObject};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ModelsStoreEntry {
    /// Persisted models of every type. Reading drops models of types this version does not know.
    pub models: Vec<AnyModel>,
    /// Unix timestamp from the remote catalog's Last-Modified header.
    pub last_modified: Option<f64>,
    /// Unix timestamp of the last completed remote check.
    pub checked_at: Option<f64>,
    /// Opaque validator from the remote catalog's ETag header, stored verbatim
    /// (quotes included) and echoed back as If-None-Match.
    pub etag: Option<String>,
    /// Where the provider fetched the catalog from, for a provider whose source can change between runs (Radius: its
    /// gateway's origin). Stored verbatim; the provider ignores a catalog of another source.
    pub source: Option<String>,
    /// The JSON object the entry was read from: see [`EntryJson`].
    pub json: EntryJson,
}

/// The JSON object a [`ModelsStoreEntry`] was read from. The TypeScript pi-ai stores entries as JavaScript objects
/// and writes them with `JSON.stringify`, so an entry built by spreading another (`{ ...stored, checkedAt }`) keeps
/// that entry's key order and every field of its models, and a remote catalog's models are saved as the catalog sent
/// them. An entry read from JSON keeps the order of its keys, the keys it does not model, and its models' JSON
/// (including models `AnyModel` cannot hold, which `models` leaves out), and writes them back while `models` is
/// unchanged. An entry built in Rust writes its fields in struct order.
#[derive(Clone, Debug, Default)]
pub struct EntryJson(Option<Arc<ReadEntry>>);

#[derive(Debug)]
struct ReadEntry {
    keys: Vec<String>,
    unmodeled: JsonObject,
    /// The JSON of the models of known types, in order.
    models: Vec<Value>,
    /// What `models` held when the entry was read.
    parsed: Vec<AnyModel>,
}

/// Entries compare by their modeled fields.
impl PartialEq for EntryJson {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

const ENTRY_KEYS: [&str; 5] = ["models", "lastModified", "checkedAt", "etag", "source"];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EntryFields<'a> {
    models: &'a [AnyModel],
    #[serde(skip_serializing_if = "Option::is_none")]
    last_modified: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checked_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadFields {
    models: Vec<Value>,
    last_modified: Option<f64>,
    checked_at: Option<f64>,
    etag: Option<String>,
    source: Option<String>,
}

impl ModelsStoreEntry {
    /// Reads an entry from its JSON object, as [`Deserialize`] does.
    pub fn from_json(object: JsonObject) -> Result<Self, serde_json::Error> {
        let keys: Vec<String> = object.keys().cloned().collect();
        let mut unmodeled = JsonObject::new();
        let mut modeled = JsonObject::new();
        for (key, value) in object {
            if ENTRY_KEYS.contains(&key.as_str()) {
                modeled.insert(key, value);
            } else {
                unmodeled.insert(key, value);
            }
        }
        let fields: ReadFields = pi_durable_rs_js::from_value(Value::Object(modeled))?;
        let models: Vec<Value> = fields
            .models
            .into_iter()
            .filter(crate::models::has_known_model_type)
            .collect();
        // A model `AnyModel` cannot hold stays in the JSON only.
        let parsed: Vec<AnyModel> = models
            .iter()
            .filter_map(|model| pi_durable_rs_js::from_value(model.clone()).ok())
            .collect();
        Ok(Self {
            models: parsed.clone(),
            last_modified: fields.last_modified,
            checked_at: fields.checked_at,
            etag: fields.etag,
            source: fields.source,
            json: EntryJson(Some(Arc::new(ReadEntry {
                keys,
                unmodeled,
                models,
                parsed,
            }))),
        })
    }

    /// The JSON object `JSON.stringify` writes for the entry.
    pub fn to_json(&self) -> JsonObject {
        let read = self.json.0.as_deref();
        let models = match read {
            Some(read) if read.parsed == self.models => Value::Array(read.models.clone()),
            _ => serde_json::to_value(&self.models).expect("models serialize"),
        };
        let fields = EntryFields {
            models: &[],
            last_modified: self.last_modified,
            checked_at: self.checked_at,
            etag: self.etag.as_deref(),
            source: self.source.as_deref(),
        };
        let Ok(Value::Object(mut fields)) = serde_json::to_value(&fields) else {
            unreachable!("an entry serializes as an object");
        };
        fields.insert("models".to_owned(), models);
        let Some(read) = read else {
            return fields;
        };
        let mut object = JsonObject::new();
        for key in &read.keys {
            if let Some(value) = fields.shift_remove(key) {
                object.insert(key.clone(), value);
            } else if let Some(value) = read.unmodeled.get(key) {
                object.insert(key.clone(), value.clone());
            }
        }
        object.extend(fields);
        object
    }
}

impl Serialize for ModelsStoreEntry {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ModelsStoreEntry {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let object = JsonObject::deserialize(deserializer)?;
        Self::from_json(object).map_err(serde::de::Error::custom)
    }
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
    use pi_durable_rs_js::abort::AbortController;

    #[tokio::test]
    async fn keeps_copies_and_honours_the_signal() {
        let store = InMemoryModelsStore::new();
        let mut entry = ModelsStoreEntry {
            etag: Some("\"v1\"".to_owned()),
            source: Some("https://gateway.example".to_owned()),
            ..Default::default()
        };
        store.write("p", &entry, None).await.unwrap();
        entry.etag = None;
        let read = store.read("p", None).await.unwrap().unwrap();
        assert_eq!(read.etag.as_deref(), Some("\"v1\""));
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            serde_json::json!({
                "models": [],
                "etag": "\"v1\"",
                "source": "https://gateway.example"
            })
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
