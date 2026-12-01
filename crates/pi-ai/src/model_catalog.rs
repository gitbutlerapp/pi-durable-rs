//! Port of packages/ai/src/model-catalog.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `ModelGroups` is the parsed JSON of a catalog file (`crates/pi-ai/data/<provider>.json`): API name to models
//!   keyed `<type>:<model id>`. The flatten functions deserialize each model into its Rust type, so they return a
//!   `serde_json::Error` for an entry that does not match it; upstream casts without checking.
//! - The type-level catalogs (`ChatModelCatalog<TGroups, TProvider>`, ...) that compute each model's id, provider
//!   and API from the JSON's type are maps from model id to model: Rust has no types computed from data.

use indexmap::IndexMap;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::types::{ClassifierModel, ImageModel, Model, ModelType};

/// A catalog file: API name, then `<type>:<model id>`, then the model.
pub type ModelGroups = IndexMap<String, Map<String, Value>>;

/// Chat models by id.
pub type ChatModelCatalog = IndexMap<String, Model>;
/// Image models by id.
pub type ImageModelCatalog = IndexMap<String, ImageModel>;
/// Classifier models by id.
pub type ClassifierModelCatalog = IndexMap<String, ClassifierModel>;

fn flatten_model_catalog<T: DeserializeOwned>(
    groups: &ModelGroups,
    r#type: ModelType,
) -> Result<IndexMap<String, T>, serde_json::Error> {
    let type_name = serde_json::to_value(r#type)?;
    let mut catalog = IndexMap::new();
    for model in groups.values().flat_map(|models| models.values()) {
        if model.get("type") != Some(&type_name) {
            continue;
        }
        let id = model
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        catalog.insert(id, serde_json::from_value(model.clone())?);
    }
    Ok(catalog)
}

pub fn flatten_chat_model_catalog(
    _provider: &str,
    groups: &ModelGroups,
) -> Result<ChatModelCatalog, serde_json::Error> {
    flatten_model_catalog(groups, ModelType::Chat)
}

pub fn flatten_image_model_catalog(
    _provider: &str,
    groups: &ModelGroups,
) -> Result<ImageModelCatalog, serde_json::Error> {
    flatten_model_catalog(groups, ModelType::Image)
}

pub fn flatten_classifier_model_catalog(
    _provider: &str,
    groups: &ModelGroups,
) -> Result<ClassifierModelCatalog, serde_json::Error> {
    flatten_model_catalog(groups, ModelType::Classifier)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flattens_each_type_across_apis() {
        let groups: ModelGroups =
            serde_json::from_str(include_str!("../data/openrouter.json")).unwrap();
        let chat = flatten_chat_model_catalog("openrouter", &groups).unwrap();
        let images = flatten_image_model_catalog("openrouter", &groups).unwrap();
        let classifiers = flatten_classifier_model_catalog("openrouter", &groups).unwrap();
        let entries: usize = groups.values().map(Map::len).sum();
        assert_eq!(chat.len() + images.len() + classifiers.len(), entries);
        assert!(!chat.is_empty() && !images.is_empty() && !classifiers.is_empty());
        assert!(chat.values().all(|model| model.provider == "openrouter"));
        let (id, model) = images.first().unwrap();
        assert_eq!(id, &model.id);
    }
}
