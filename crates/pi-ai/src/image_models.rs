//! Port of packages/ai/src/image-models.ts at upstream 0b251093e.
//!
//! Compat reads of the generated catalog restricted to image models. New code
//! uses `Models.getModelOfType("image", ...)` or `getBuiltinImageModel()` from `providers/all`.
//!
//! Deviations:
//! - `IMAGE_MODELS` of `models.generated.ts` (not ported: the generator stays upstream) is `CATALOG_FILES`, the
//!   catalog data in `crates/pi-ai/data/` in the generated file's provider order, flattened with
//!   `flatten_image_model_catalog` as each `<provider>.models.ts` does.
//! - `BuiltinImageProvider` and the per-model types are strings and `ImageModel`: Rust has no types computed from
//!   the catalog. An unknown provider or model id is `None` (upstream's `undefined`).

use std::sync::LazyLock;

use indexmap::IndexMap;

use crate::model_catalog::{ModelGroups, flatten_image_model_catalog};
use crate::types::ImageModel;

/// Every provider's catalog file, in the order of `models.generated.ts`.
const CATALOG_FILES: [(&str, &str); 43] = [
    (
        "amazon-bedrock",
        include_str!("../data/amazon-bedrock.json"),
    ),
    ("ant-ling", include_str!("../data/ant-ling.json")),
    ("anthropic", include_str!("../data/anthropic.json")),
    ("azure", include_str!("../data/azure.json")),
    ("baseten", include_str!("../data/baseten.json")),
    ("cerebras", include_str!("../data/cerebras.json")),
    (
        "cloudflare-ai-gateway",
        include_str!("../data/cloudflare-ai-gateway.json"),
    ),
    (
        "cloudflare-workers-ai",
        include_str!("../data/cloudflare-workers-ai.json"),
    ),
    ("deepseek", include_str!("../data/deepseek.json")),
    ("fireworks", include_str!("../data/fireworks.json")),
    (
        "github-copilot",
        include_str!("../data/github-copilot.json"),
    ),
    ("google", include_str!("../data/google.json")),
    ("google-vertex", include_str!("../data/google-vertex.json")),
    ("groq", include_str!("../data/groq.json")),
    ("huggingface", include_str!("../data/huggingface.json")),
    ("kimi-coding", include_str!("../data/kimi-coding.json")),
    ("meta", include_str!("../data/meta.json")),
    ("minimax", include_str!("../data/minimax.json")),
    ("minimax-cn", include_str!("../data/minimax-cn.json")),
    ("mistral", include_str!("../data/mistral.json")),
    ("moonshotai", include_str!("../data/moonshotai.json")),
    ("moonshotai-cn", include_str!("../data/moonshotai-cn.json")),
    ("nvidia", include_str!("../data/nvidia.json")),
    ("openai", include_str!("../data/openai.json")),
    ("openai-codex", include_str!("../data/openai-codex.json")),
    ("opencode", include_str!("../data/opencode.json")),
    ("opencode-go", include_str!("../data/opencode-go.json")),
    ("openrouter", include_str!("../data/openrouter.json")),
    (
        "qwen-token-plan",
        include_str!("../data/qwen-token-plan.json"),
    ),
    (
        "qwen-token-plan-cn",
        include_str!("../data/qwen-token-plan-cn.json"),
    ),
    (
        "qwen-token-plan-individual",
        include_str!("../data/qwen-token-plan-individual.json"),
    ),
    (
        "qwen-token-plan-individual-cn",
        include_str!("../data/qwen-token-plan-individual-cn.json"),
    ),
    ("radius", include_str!("../data/radius.json")),
    ("together", include_str!("../data/together.json")),
    ("typesafe", include_str!("../data/typesafe.json")),
    (
        "vercel-ai-gateway",
        include_str!("../data/vercel-ai-gateway.json"),
    ),
    ("xai", include_str!("../data/xai.json")),
    ("xiaomi", include_str!("../data/xiaomi.json")),
    (
        "xiaomi-token-plan-ams",
        include_str!("../data/xiaomi-token-plan-ams.json"),
    ),
    (
        "xiaomi-token-plan-cn",
        include_str!("../data/xiaomi-token-plan-cn.json"),
    ),
    (
        "xiaomi-token-plan-sgp",
        include_str!("../data/xiaomi-token-plan-sgp.json"),
    ),
    ("zai", include_str!("../data/zai.json")),
    ("zai-coding-cn", include_str!("../data/zai-coding-cn.json")),
];

static IMAGE_MODELS_BY_PROVIDER: LazyLock<IndexMap<String, IndexMap<String, ImageModel>>> =
    LazyLock::new(|| {
        let mut image_models_by_provider = IndexMap::new();
        for (provider, text) in CATALOG_FILES {
            let groups: ModelGroups = serde_json::from_str(text)
                .unwrap_or_else(|error| panic!("catalog data of {provider}: {error}"));
            let models = flatten_image_model_catalog(provider, &groups)
                .unwrap_or_else(|error| panic!("image models of {provider}: {error}"));
            let mut image_models = IndexMap::new();
            for model in models.into_values() {
                image_models.insert(model.id.clone(), model);
            }
            if !image_models.is_empty() {
                image_models_by_provider.insert(provider.to_owned(), image_models);
            }
        }
        image_models_by_provider
    });

/// Deprecated upstream: a static catalog read. Use `getBuiltinImageModel` from "@earendil-works/pi-ai/providers/all"
/// or `Models.getModelOfType("image", ...)`.
pub fn get_image_model(provider: &str, model_id: &str) -> Option<&'static ImageModel> {
    IMAGE_MODELS_BY_PROVIDER.get(provider)?.get(model_id)
}

/// Deprecated upstream: a static catalog read. Use `Models.getProviders()`.
pub fn get_image_providers() -> Vec<String> {
    IMAGE_MODELS_BY_PROVIDER.keys().cloned().collect()
}

/// Deprecated upstream: a static catalog read. Use `getBuiltinImageModels` from "@earendil-works/pi-ai/providers/all"
/// or `Models.getModelsOfType("image")`.
pub fn get_image_models(provider: &str) -> Vec<&'static ImageModel> {
    IMAGE_MODELS_BY_PROVIDER
        .get(provider)
        .map(|models| models.values().collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_image_models_of_the_catalog() {
        let providers = get_image_providers();
        assert!(providers.iter().any(|provider| provider == "openrouter"));
        let models = get_image_models("openrouter");
        assert!(!models.is_empty());
        let first = models[0];
        assert_eq!(get_image_model("openrouter", &first.id), Some(first));
        assert_eq!(first.provider, "openrouter");
        assert!(get_image_model("openrouter", "no-such-model").is_none());
        assert!(get_image_models("anthropic").is_empty());
    }
}
