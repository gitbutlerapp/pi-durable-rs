//! Port of packages/ai/src/providers/model-schema.ts at upstream 0b251093e. Task ai-models-schema: replace this stub.
//!
//! Early: the static types below are needed by ai-types (`types.rs` uses and re-exports them). Task ai-models-schema
//! ports the schemas and finishes the file.

use serde::{Deserialize, Serialize};

use crate::types::deserialize_some;

// early: needed by ai-types
pub const THINKING_LEVELS: [ThinkingLevel; 6] = [
    ThinkingLevel::Minimal,
    ThinkingLevel::Low,
    ThinkingLevel::Medium,
    ThinkingLevel::High,
    ThinkingLevel::Xhigh,
    ThinkingLevel::Max,
];
// early: needed by ai-types
pub const MODEL_THINKING_LEVELS: [ModelThinkingLevel; 7] = [
    ModelThinkingLevel::Off,
    ModelThinkingLevel::Minimal,
    ModelThinkingLevel::Low,
    ModelThinkingLevel::Medium,
    ModelThinkingLevel::High,
    ModelThinkingLevel::Xhigh,
    ModelThinkingLevel::Max,
];
// early: needed by ai-types
pub const MODEL_INPUT_MODALITIES: [ModelInputModality; 2] =
    [ModelInputModality::Text, ModelInputModality::Image];
// early: needed by ai-types
pub const CACHE_RETENTIONS: [CacheRetention; 3] = [
    CacheRetention::None,
    CacheRetention::Short,
    CacheRetention::Long,
];

// early: needed by ai-types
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

// early: needed by ai-types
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

// early: needed by ai-types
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

// early: needed by ai-types
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelInputModality {
    Text,
    Image,
}

// early: needed by ai-types
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheRetention {
    None,
    Short,
    Long,
}

// early: needed by ai-types
/// Best-effort prompt cache lifetime in seconds for the short and long retention tiers. Pi warms only tiers with a
/// known lifetime.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ModelPromptCache {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub short: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub long: Option<f64>,
}

// early: needed by ai-types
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

// early: needed by ai-types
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

// early: needed by ai-types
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

// early: needed by ai-types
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

// early: needed by ai-types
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

// early: needed by ai-types
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelInputLimits {
    /// Maximum serialized provider request size in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_request_bytes: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub images: Option<ModelImageInputLimits>,
}
