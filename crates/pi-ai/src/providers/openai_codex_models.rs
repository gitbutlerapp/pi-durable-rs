//! Port of packages/ai/src/providers/openai-codex.models.ts at upstream 0b251093e.
//!
//! This file is auto-generated upstream by catalog/generate.ts. It loads crates/pi-ai/data/openai-codex.json, the catalog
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
    serde_json::from_str(include_str!("../../data/openai-codex.json"))
        .expect("crates/pi-ai/data/openai-codex.json is a model catalog")
});

pub static OPENAI_CODEX_MODELS: LazyLock<ChatModelCatalog> = LazyLock::new(|| {
    flatten_chat_model_catalog("openai-codex", &VALUES)
        .expect("openai-codex chat models match Model")
});

pub static OPENAI_CODEX_IMAGE_MODELS: LazyLock<ImageModelCatalog> = LazyLock::new(|| {
    flatten_image_model_catalog("openai-codex", &VALUES)
        .expect("openai-codex image models match ImageModel")
});

pub static OPENAI_CODEX_CLASSIFIER_MODELS: LazyLock<ClassifierModelCatalog> = LazyLock::new(|| {
    flatten_classifier_model_catalog("openai-codex", &VALUES)
        .expect("openai-codex classifier models match ClassifierModel")
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_the_openai_codex_catalog() {
        assert!(!OPENAI_CODEX_MODELS.is_empty());
        assert!(
            OPENAI_CODEX_MODELS
                .iter()
                .all(|(id, model)| *id == model.id && model.provider == "openai-codex")
        );
        assert!(
            OPENAI_CODEX_IMAGE_MODELS
                .values()
                .all(|model| model.provider == "openai-codex")
        );
        assert!(
            OPENAI_CODEX_CLASSIFIER_MODELS
                .values()
                .all(|model| model.provider == "openai-codex")
        );
    }
}
