//! Port of packages/ai/src/providers/all.ts at upstream 0b251093e.
//!
//! Partial (tasks.toml): `builtinProviders()` registers anthropic, openai-codex and typesafe now; the other providers
//! come in phase 7. The faux provider is not built in upstream either: tests register it themselves.
//!
//! Not ported:
//! - The other 40 provider factories (`amazonBedrockProvider`, `antLingProvider`, ...) and the `radiusProvider`
//!   re-export: phase 7.
//!
//! Deviations:
//! - `MODELS`, `IMAGE_MODELS` and `CLASSIFIER_MODELS` come from packages/ai/src/models.generated.ts, which the
//!   catalog generator writes and sync/paths.toml leaves out. Here they are [`BUILTIN_CATALOGS`]: every catalog file
//!   in crates/pi-ai/data, flattened per provider, in the generated file's provider order. So the getters cover
//!   every built-in provider's models, including providers whose factories come in phase 7.
//! - The typed getters (`getBuiltinModel<TProvider, TModelId>`) take strings and return `Option`: Rust has no types
//!   computed from the catalog. `BuiltinProvider` is a provider id string.

use std::sync::LazyLock;

use chrono::DateTime;
use indexmap::IndexMap;

use crate::model_catalog::{
    ChatModelCatalog, ClassifierModelCatalog, ImageModelCatalog, ModelGroups,
    flatten_chat_model_catalog, flatten_classifier_model_catalog, flatten_image_model_catalog,
};
use crate::models::{CreateModelsOptions, MutableModels, Provider, create_models};
use crate::providers::anthropic::anthropic_provider;
use crate::providers::openai_codex::openai_codex_provider;
use crate::providers::typesafe::typesafe_provider;
use crate::types::{AnyModel, ClassifierModel, ImageModel, Model};

/// Providers present in the generated catalog.
pub type BuiltinProvider = String;

/// The catalog files of models.generated.ts, in its order.
const CATALOG_FILES: &[(&str, &str)] = &[
    (
        "amazon-bedrock",
        include_str!("../../data/amazon-bedrock.json"),
    ),
    ("ant-ling", include_str!("../../data/ant-ling.json")),
    ("anthropic", include_str!("../../data/anthropic.json")),
    ("azure", include_str!("../../data/azure.json")),
    ("baseten", include_str!("../../data/baseten.json")),
    ("cerebras", include_str!("../../data/cerebras.json")),
    (
        "cloudflare-ai-gateway",
        include_str!("../../data/cloudflare-ai-gateway.json"),
    ),
    (
        "cloudflare-workers-ai",
        include_str!("../../data/cloudflare-workers-ai.json"),
    ),
    ("deepseek", include_str!("../../data/deepseek.json")),
    ("fireworks", include_str!("../../data/fireworks.json")),
    (
        "github-copilot",
        include_str!("../../data/github-copilot.json"),
    ),
    ("google", include_str!("../../data/google.json")),
    (
        "google-vertex",
        include_str!("../../data/google-vertex.json"),
    ),
    ("groq", include_str!("../../data/groq.json")),
    ("huggingface", include_str!("../../data/huggingface.json")),
    ("kimi-coding", include_str!("../../data/kimi-coding.json")),
    ("meta", include_str!("../../data/meta.json")),
    ("minimax", include_str!("../../data/minimax.json")),
    ("minimax-cn", include_str!("../../data/minimax-cn.json")),
    ("mistral", include_str!("../../data/mistral.json")),
    ("moonshotai", include_str!("../../data/moonshotai.json")),
    (
        "moonshotai-cn",
        include_str!("../../data/moonshotai-cn.json"),
    ),
    ("nvidia", include_str!("../../data/nvidia.json")),
    ("openai", include_str!("../../data/openai.json")),
    ("openai-codex", include_str!("../../data/openai-codex.json")),
    ("opencode", include_str!("../../data/opencode.json")),
    ("opencode-go", include_str!("../../data/opencode-go.json")),
    ("openrouter", include_str!("../../data/openrouter.json")),
    (
        "qwen-token-plan",
        include_str!("../../data/qwen-token-plan.json"),
    ),
    (
        "qwen-token-plan-cn",
        include_str!("../../data/qwen-token-plan-cn.json"),
    ),
    (
        "qwen-token-plan-individual",
        include_str!("../../data/qwen-token-plan-individual.json"),
    ),
    (
        "qwen-token-plan-individual-cn",
        include_str!("../../data/qwen-token-plan-individual-cn.json"),
    ),
    ("radius", include_str!("../../data/radius.json")),
    ("together", include_str!("../../data/together.json")),
    ("typesafe", include_str!("../../data/typesafe.json")),
    (
        "vercel-ai-gateway",
        include_str!("../../data/vercel-ai-gateway.json"),
    ),
    ("xai", include_str!("../../data/xai.json")),
    ("xiaomi", include_str!("../../data/xiaomi.json")),
    (
        "xiaomi-token-plan-ams",
        include_str!("../../data/xiaomi-token-plan-ams.json"),
    ),
    (
        "xiaomi-token-plan-cn",
        include_str!("../../data/xiaomi-token-plan-cn.json"),
    ),
    (
        "xiaomi-token-plan-sgp",
        include_str!("../../data/xiaomi-token-plan-sgp.json"),
    ),
    ("zai", include_str!("../../data/zai.json")),
    (
        "zai-coding-cn",
        include_str!("../../data/zai-coding-cn.json"),
    ),
];

/// One provider's flattened catalogs.
pub struct BuiltinCatalog {
    pub models: ChatModelCatalog,
    pub image_models: ImageModelCatalog,
    pub classifier_models: ClassifierModelCatalog,
}

/// `MODELS`, `IMAGE_MODELS` and `CLASSIFIER_MODELS` of models.generated.ts, by provider.
pub static BUILTIN_CATALOGS: LazyLock<IndexMap<&'static str, BuiltinCatalog>> =
    LazyLock::new(|| {
        CATALOG_FILES
            .iter()
            .map(|(provider, json)| {
                let groups: ModelGroups = serde_json::from_str(json)
                    .unwrap_or_else(|error| panic!("crates/pi-ai/data/{provider}.json: {error}"));
                let catalog = BuiltinCatalog {
                    models: flatten_chat_model_catalog(provider, &groups)
                        .unwrap_or_else(|error| panic!("{provider} chat models: {error}")),
                    image_models: flatten_image_model_catalog(provider, &groups)
                        .unwrap_or_else(|error| panic!("{provider} image models: {error}")),
                    classifier_models: flatten_classifier_model_catalog(provider, &groups)
                        .unwrap_or_else(|error| panic!("{provider} classifier models: {error}")),
                };
                (*provider, catalog)
            })
            .collect()
    });

/// `generatedAt` of crates/pi-ai/data/.manifest.json.
static MODEL_DATA_GENERATED_AT: LazyLock<Option<String>> = LazyLock::new(|| {
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../data/.manifest.json")).ok()?;
    manifest
        .get("generatedAt")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
});

/// Typed read of one generated built-in chat model.
pub fn get_builtin_model(provider: &str, model_id: &str) -> Option<Model> {
    BUILTIN_CATALOGS
        .get(provider)?
        .models
        .get(model_id)
        .cloned()
}

/// Typed read of one generated built-in image model.
pub fn get_builtin_image_model(provider: &str, model_id: &str) -> Option<ImageModel> {
    BUILTIN_CATALOGS
        .get(provider)?
        .image_models
        .get(model_id)
        .cloned()
}

/// Typed read of one generated built-in classifier model.
pub fn get_builtin_classifier_model(provider: &str, model_id: &str) -> Option<ClassifierModel> {
    BUILTIN_CATALOGS
        .get(provider)?
        .classifier_models
        .get(model_id)
        .cloned()
}

pub fn get_builtin_providers() -> Vec<BuiltinProvider> {
    BUILTIN_CATALOGS
        .keys()
        .map(|provider| (*provider).to_owned())
        .collect()
}

/// Generation timestamp shared by all built-in provider catalogs.
pub fn get_builtin_model_data_generated_at() -> Option<f64> {
    let generated_at = MODEL_DATA_GENERATED_AT.as_deref()?;
    DateTime::parse_from_rfc3339(generated_at)
        .ok()
        .map(|time| time.timestamp_millis() as f64)
}

pub fn get_builtin_models(provider: &str) -> Vec<Model> {
    BUILTIN_CATALOGS
        .get(provider)
        .map(|catalog| catalog.models.values().cloned().collect())
        .unwrap_or_default()
}

pub fn get_builtin_image_models(provider: &str) -> Vec<ImageModel> {
    BUILTIN_CATALOGS
        .get(provider)
        .map(|catalog| catalog.image_models.values().cloned().collect())
        .unwrap_or_default()
}

pub fn get_builtin_classifier_models(provider: &str) -> Vec<ClassifierModel> {
    BUILTIN_CATALOGS
        .get(provider)
        .map(|catalog| catalog.classifier_models.values().cloned().collect())
        .unwrap_or_default()
}

pub fn get_all_builtin_models(provider: &str) -> Vec<AnyModel> {
    get_builtin_models(provider)
        .into_iter()
        .map(AnyModel::Chat)
        .chain(
            get_builtin_image_models(provider)
                .into_iter()
                .map(AnyModel::Image),
        )
        .chain(
            get_builtin_classifier_models(provider)
                .into_iter()
                .map(AnyModel::Classifier),
        )
        .collect()
}

/// All built-in providers, freshly constructed.
pub fn builtin_providers() -> Vec<Provider> {
    vec![
        anthropic_provider(),
        openai_codex_provider(),
        typesafe_provider(),
    ]
}

/// A `Models` collection with every built-in provider registered.
pub fn builtin_models(options: Option<CreateModelsOptions>) -> std::sync::Arc<dyn MutableModels> {
    let models = create_models(options);
    for provider in builtin_providers() {
        models.set_provider(provider);
    }
    models
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::BaseModel;

    #[test]
    fn reads_every_generated_catalog() {
        let providers = get_builtin_providers();
        assert_eq!(providers.len(), 43);
        assert_eq!(
            providers.first().map(String::as_str),
            Some("amazon-bedrock")
        );
        for provider in &providers {
            assert!(
                get_all_builtin_models(provider)
                    .iter()
                    .all(|model| model.provider() == provider),
                "{provider}"
            );
        }
        let codex = get_builtin_models("openai-codex");
        let first = &codex[0];
        assert_eq!(
            get_builtin_model("openai-codex", &first.id).as_ref(),
            Some(first)
        );
        assert!(get_builtin_model("openai-codex", "missing").is_none());
        assert!(get_builtin_models("missing").is_empty());
        assert!(get_builtin_image_model("missing", "m").is_none());
        assert!(get_builtin_classifier_model("missing", "m").is_none());
    }

    #[test]
    fn reads_the_generation_timestamp() {
        let generated_at = get_builtin_model_data_generated_at().unwrap();
        assert_eq!(
            generated_at,
            DateTime::parse_from_rfc3339("2026-12-05T11:15:46.141Z")
                .unwrap()
                .timestamp_millis() as f64
        );
    }

    #[test]
    fn registers_the_ported_providers() {
        let ids: Vec<String> = builtin_providers()
            .into_iter()
            .map(|provider| provider.id)
            .collect();
        assert_eq!(ids, ["anthropic", "openai-codex", "typesafe"]);
        let models = builtin_models(None);
        let anthropic = get_builtin_models("anthropic");
        let model = models.get_model("anthropic", &anthropic[0].id).unwrap();
        assert_eq!(model.api, "anthropic-messages");
        assert_eq!(
            models.get_models(Some("openai-codex")).len(),
            get_builtin_models("openai-codex").len()
        );
        assert!(models.get_models(Some("openai")).is_empty());
    }
}
