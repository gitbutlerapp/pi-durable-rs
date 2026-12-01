//! Port of packages/ai/src/providers/model-schema.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The schemas are `LazyLock` statics built with pi-schema's builders; their JSON equals upstream's.
//! - The static types are Rust types written out next to the schemas (TypeScript derives them with `Static`): the
//!   closed string unions are enums, numbers are `f64`, and `ThinkingLevelMap`'s `string | null` values are
//!   `Option<Option<String>>`.

use std::sync::LazyLock;

use pi_schema::builders::{Property, Schema, arr, int, nul, num, one_of, opt, str, union};
use serde::{Deserialize, Serialize};

use crate::providers::schema_builders::open_object as object;
use crate::types::deserialize_some;

pub const THINKING_LEVELS: [ThinkingLevel; 6] = [
    ThinkingLevel::Minimal,
    ThinkingLevel::Low,
    ThinkingLevel::Medium,
    ThinkingLevel::High,
    ThinkingLevel::Xhigh,
    ThinkingLevel::Max,
];
pub const MODEL_THINKING_LEVELS: [ModelThinkingLevel; 7] = [
    ModelThinkingLevel::Off,
    ModelThinkingLevel::Minimal,
    ModelThinkingLevel::Low,
    ModelThinkingLevel::Medium,
    ModelThinkingLevel::High,
    ModelThinkingLevel::Xhigh,
    ModelThinkingLevel::Max,
];
pub const MODEL_INPUT_MODALITIES: [ModelInputModality; 2] =
    [ModelInputModality::Text, ModelInputModality::Image];
pub const CACHE_RETENTIONS: [CacheRetention; 3] = [
    CacheRetention::None,
    CacheRetention::Short,
    CacheRetention::Long,
];

pub const MODEL_PROMPT_CACHE_RETENTIONS: [CacheRetention; 2] =
    [CacheRetention::Short, CacheRetention::Long];

fn names<T: Serialize>(values: &[T]) -> Vec<serde_json::Value> {
    values
        .iter()
        .map(|value| serde_json::to_value(value).expect("a level name is a string"))
        .collect()
}

pub static THINKING_LEVEL_SCHEMA: LazyLock<Schema<ThinkingLevel>> =
    LazyLock::new(|| one_of(names(&THINKING_LEVELS)).typed());
pub static MODEL_THINKING_LEVEL_SCHEMA: LazyLock<Schema<ModelThinkingLevel>> =
    LazyLock::new(|| one_of(names(&MODEL_THINKING_LEVELS)).typed());
pub static MODEL_INPUT_MODALITY_SCHEMA: LazyLock<Schema<ModelInputModality>> =
    LazyLock::new(|| one_of(names(&MODEL_INPUT_MODALITIES)).typed());
pub static CACHE_RETENTION_SCHEMA: LazyLock<Schema<CacheRetention>> =
    LazyLock::new(|| one_of(names(&CACHE_RETENTIONS)).typed());

fn thinking_level_map_value_schema() -> Schema {
    union([str().into(), nul().into()])
}

pub static THINKING_LEVEL_MAP_SCHEMA: LazyLock<Schema<ThinkingLevelMap>> = LazyLock::new(|| {
    object([
        ("off", opt(thinking_level_map_value_schema()).into()),
        ("minimal", opt(thinking_level_map_value_schema()).into()),
        ("low", opt(thinking_level_map_value_schema()).into()),
        ("medium", opt(thinking_level_map_value_schema()).into()),
        ("high", opt(thinking_level_map_value_schema()).into()),
        ("xhigh", opt(thinking_level_map_value_schema()).into()),
        ("max", opt(thinking_level_map_value_schema()).into()),
    ])
    .description(
        "Provider value sent for each thinking level. A string is sent to the provider; null hides the level. Levels left out use the provider's default value for off through high; xhigh and max are opt-in and only offered when mapped to a string.",
    )
    .typed()
});

fn prompt_cache_lifetime_schema() -> Schema<f64> {
    num().exclusive_minimum(0)
}

pub static MODEL_PROMPT_CACHE_SCHEMA: LazyLock<Schema<ModelPromptCache>> = LazyLock::new(|| {
    object([
        ("short", opt(prompt_cache_lifetime_schema()).into()),
        ("long", opt(prompt_cache_lifetime_schema()).into()),
    ])
    .description(
        "Best-effort prompt cache lifetime in seconds for the short and long retention tiers. Pi warms only tiers with a known lifetime.",
    )
    .typed()
});

fn model_cost_rates_properties() -> Vec<(&'static str, Property)> {
    vec![
        (
            "input",
            num()
                .description("Input cost in USD per million tokens.")
                .into(),
        ),
        (
            "output",
            num()
                .description("Output cost in USD per million tokens.")
                .into(),
        ),
        (
            "cacheRead",
            num()
                .description("Cache-read cost in USD per million tokens.")
                .into(),
        ),
        (
            "cacheWrite",
            num()
                .description("Cache-write cost in USD per million tokens.")
                .into(),
        ),
    ]
}

pub static MODEL_COST_RATES_SCHEMA: LazyLock<Schema<ModelCostRates>> =
    LazyLock::new(|| object(model_cost_rates_properties()).typed());
pub static MODEL_COST_TIER_SCHEMA: LazyLock<Schema<ModelCostTier>> = LazyLock::new(|| {
    let mut properties = vec![(
        "inputTokensAbove",
        num()
            .description("Use this tier when total request input exceeds this token count.")
            .into(),
    )];
    properties.extend(model_cost_rates_properties());
    object(properties).typed()
});
pub static MODEL_COST_SCHEMA: LazyLock<Schema<ModelCost>> = LazyLock::new(|| {
    let mut properties = model_cost_rates_properties();
    properties.push((
        "imageOutput",
        opt(num().description(
            "Image output cost in USD per million tokens, for models that generate images. Image output tokens use this rate and the rest of output (text and reasoning) uses `output`. Unset means image tokens cost `output`.",
        ))
        .into(),
    ));
    properties.push((
        "tiers",
        opt(arr(MODEL_COST_TIER_SCHEMA.clone()).description(
            "Request-wide pricing tiers. The highest matching input threshold applies to the full request.",
        ))
        .into(),
    ));
    object(properties).typed()
});

fn model_image_resize_properties() -> Vec<(&'static str, Property)> {
    vec![
        ("maxWidth", opt(int().minimum(1)).into()),
        ("maxHeight", opt(int().minimum(1)).into()),
        (
            "maxBytes",
            opt(int()
                .minimum(1)
                .description("Maximum base64-encoded payload size in bytes."))
            .into(),
        ),
        ("jpegQuality", opt(int().minimum(1).maximum(100)).into()),
    ]
}

/// `modelImageResizeOptions(options)`: the caller adds the annotations.
fn model_image_resize_options() -> Schema<ModelImageResizeOptions> {
    object(model_image_resize_properties()).typed()
}

pub static MODEL_IMAGE_RESIZE_OPTIONS_SCHEMA: LazyLock<Schema<ModelImageResizeOptions>> =
    LazyLock::new(model_image_resize_options);

pub static MODEL_IMAGE_INPUT_LIMITS_SCHEMA: LazyLock<Schema<ModelImageInputLimits>> = LazyLock::new(
    || {
        object([
        (
            "resize",
            opt(model_image_resize_options()
                .description("Cache-safe resize profile applied before a new image enters conversation history."))
            .into(),
        ),
        (
            "maxPerMessage",
            opt(int().minimum(1).description("Maximum images accepted in one provider message.")).into(),
        ),
        (
            "maxPerRequest",
            opt(int().minimum(1).description("Maximum images accepted across one provider request.")).into(),
        ),
    ])
    .typed()
    },
);

pub static MODEL_INPUT_LIMITS_SCHEMA: LazyLock<Schema<ModelInputLimits>> = LazyLock::new(|| {
    object([
        (
            "maxRequestBytes",
            opt(int()
                .minimum(1)
                .description("Maximum serialized provider request size in bytes."))
            .into(),
        ),
        (
            "images",
            opt(MODEL_IMAGE_INPUT_LIMITS_SCHEMA.clone()).into(),
        ),
    ])
    .typed()
});

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThinkingLevel {
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelThinkingLevel {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

/// Provider value sent for each thinking level. A string is sent to the provider; null hides the level. Levels left
/// out use the provider's default value for off through high; xhigh and max are opt-in and only offered when mapped
/// to a string.
///
/// Each field is `None` when left out and `Some(None)` for `null`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingLevelMap {
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub off: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub minimal: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub low: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub medium: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub high: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub xhigh: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub max: Option<Option<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelInputModality {
    Text,
    Image,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheRetention {
    None,
    Short,
    Long,
}

/// Best-effort prompt cache lifetime in seconds for the short and long retention tiers. Pi warms only tiers with a
/// known lifetime.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ModelPromptCache {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub short: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub long: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCostRates {
    /// Input cost in USD per million tokens.
    pub input: f64,
    /// Output cost in USD per million tokens.
    pub output: f64,
    /// Cache-read cost in USD per million tokens.
    pub cache_read: f64,
    /// Cache-write cost in USD per million tokens.
    pub cache_write: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCostTier {
    /// Use this tier when total request input exceeds this token count.
    pub input_tokens_above: f64,
    /// Input cost in USD per million tokens.
    pub input: f64,
    /// Output cost in USD per million tokens.
    pub output: f64,
    /// Cache-read cost in USD per million tokens.
    pub cache_read: f64,
    /// Cache-write cost in USD per million tokens.
    pub cache_write: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCost {
    /// Input cost in USD per million tokens.
    pub input: f64,
    /// Output cost in USD per million tokens.
    pub output: f64,
    /// Cache-read cost in USD per million tokens.
    pub cache_read: f64,
    /// Cache-write cost in USD per million tokens.
    pub cache_write: f64,
    /// Image output cost in USD per million tokens, for models that generate images. Image output tokens use this
    /// rate and the rest of output (text and reasoning) uses `output`. Unset means image tokens cost `output`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_output: Option<f64>,
    /// Request-wide pricing tiers. The highest matching input threshold applies to the full request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tiers: Option<Vec<ModelCostTier>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelImageResizeOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_width: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_height: Option<f64>,
    /// Maximum base64-encoded payload size in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jpeg_quality: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelImageInputLimits {
    /// Cache-safe resize profile applied before a new image enters conversation history.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resize: Option<ModelImageResizeOptions>,
    /// Maximum images accepted in one provider message.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_per_message: Option<f64>,
    /// Maximum images accepted across one provider request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_per_request: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelInputLimits {
    /// Maximum serialized provider request size in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_request_bytes: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub images: Option<ModelImageInputLimits>,
}
