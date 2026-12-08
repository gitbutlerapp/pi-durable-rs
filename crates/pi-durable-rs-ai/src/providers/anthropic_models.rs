//! The anthropic model catalog, loaded from crates/pi-durable-rs-ai/data/anthropic.json (see crates/pi-durable-rs-ai/data/SOURCE.md).
//! The catalogs are maps from model id to model, built on first use.

use std::sync::LazyLock;

use crate::model_catalog::{
    ChatModelCatalog, ClassifierModelCatalog, ImageModelCatalog, ModelGroups,
    flatten_chat_model_catalog, flatten_classifier_model_catalog, flatten_image_model_catalog,
};

static VALUES: LazyLock<ModelGroups> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../data/anthropic.json"))
        .expect("crates/pi-durable-rs-ai/data/anthropic.json is a model catalog")
});

pub static ANTHROPIC_MODELS: LazyLock<ChatModelCatalog> = LazyLock::new(|| {
    flatten_chat_model_catalog("anthropic", &VALUES).expect("anthropic chat models match Model")
});

pub static ANTHROPIC_IMAGE_MODELS: LazyLock<ImageModelCatalog> = LazyLock::new(|| {
    flatten_image_model_catalog("anthropic", &VALUES)
        .expect("anthropic image models match ImageModel")
});

pub static ANTHROPIC_CLASSIFIER_MODELS: LazyLock<ClassifierModelCatalog> = LazyLock::new(|| {
    flatten_classifier_model_catalog("anthropic", &VALUES)
        .expect("anthropic classifier models match ClassifierModel")
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_the_anthropic_catalog() {
        assert!(!ANTHROPIC_MODELS.is_empty());
        assert!(
            ANTHROPIC_MODELS
                .iter()
                .all(|(id, model)| *id == model.id && model.provider == "anthropic")
        );
        assert!(
            ANTHROPIC_IMAGE_MODELS
                .values()
                .all(|model| model.provider == "anthropic")
        );
        assert!(
            ANTHROPIC_CLASSIFIER_MODELS
                .values()
                .all(|model| model.provider == "anthropic")
        );
    }
}
