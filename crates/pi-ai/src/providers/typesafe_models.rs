//! Port of packages/ai/src/providers/typesafe.models.ts at upstream 0b251093e.
//!
//! This file is auto-generated upstream by catalog/generate.ts. It loads crates/pi-ai/data/typesafe.json, the catalog
//! data upstream hydrates into packages/ai/src/providers/data/ (crates/pi-ai/data/SOURCE.md).
//!
//! Deviations:
//! - The catalogs are maps from model id to model, built on first use; upstream builds them at import.

use std::sync::LazyLock;

use crate::model_catalog::{
    ChatModelCatalog, ClassifierModelCatalog, ImageModelCatalog, ModelGroups,
    flatten_chat_model_catalog, flatten_classifier_model_catalog, flatten_image_model_catalog,
};

static VALUES: LazyLock<ModelGroups> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../data/typesafe.json"))
        .expect("crates/pi-ai/data/typesafe.json is a model catalog")
});

pub static TYPESAFE_MODELS: LazyLock<ChatModelCatalog> = LazyLock::new(|| {
    flatten_chat_model_catalog("typesafe", &VALUES).expect("typesafe chat models match Model")
});

pub static TYPESAFE_IMAGE_MODELS: LazyLock<ImageModelCatalog> = LazyLock::new(|| {
    flatten_image_model_catalog("typesafe", &VALUES)
        .expect("typesafe image models match ImageModel")
});

pub static TYPESAFE_CLASSIFIER_MODELS: LazyLock<ClassifierModelCatalog> = LazyLock::new(|| {
    flatten_classifier_model_catalog("typesafe", &VALUES)
        .expect("typesafe classifier models match ClassifierModel")
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_the_typesafe_catalog() {
        assert!(TYPESAFE_MODELS.is_empty());
        assert!(TYPESAFE_IMAGE_MODELS.is_empty());
        let jev = &TYPESAFE_CLASSIFIER_MODELS["jev-latest"];
        assert_eq!(jev.api, "typesafe-system-one");
        assert_eq!(jev.provider, "typesafe");
    }
}
