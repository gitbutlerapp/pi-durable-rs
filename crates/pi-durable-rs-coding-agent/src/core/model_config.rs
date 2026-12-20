//! Immutable, credential-blind models.json snapshot.
//!
//! - The TypeBox schemas are their JSON (`Type.Object` is `{ type: "object", properties, required }`, `Type.Record`
//!   with string keys is `patternProperties` `"^.*$"`), checked with pi-schema's TypeBox checker and errors
//!   (`pi_durable_rs_schema::typebox_errors`) instead of `typebox/compile`, so the errors and their messages are TypeBox's. The
//!   static types (`Static<typeof ...>`) are serde structs.
//! - [`strip_json_comments`] below is `stripJsonComments`.
//! - `deepFreeze(structuredClone(provider))` is an `Arc` of an owned value: nothing can change it.
//! - A path `normalizePath` cannot convert (a malformed `file:` URL) is a load error (`Failed to load models.json:
//!   ...`).

use std::sync::{Arc, LazyLock};

use indexmap::IndexMap;
use pi_durable_rs_ai::types::{
    ChatModelType, ClassifierModelType, ImageModelOutput, ImageModelType, JsonObject, ModelCost,
    ModelCostTier, ModelInputLimits, ModelInputModality, ModelPromptCache, ModelType,
    SamplingParams, SamplingParamsByThinkingLevel, ThinkingLevelMap,
};
use pi_durable_rs_schema::typebox_errors::{self, TypeBoxError};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::core::auth_storage::ErrnoException;
use crate::core::pi_ai_schemas::{
    MODEL_COST_SCHEMA, MODEL_INPUT_LIMITS_SCHEMA, MODEL_INPUT_MODALITY_SCHEMA,
    MODEL_PROMPT_CACHE_SCHEMA, PARTIAL_MODEL_COST_SCHEMA, PROVIDER_COMPAT_SCHEMA,
    SYSTEM_ONE_COMPAT_SCHEMA, THINKING_LEVEL_MAP_SCHEMA,
};
use crate::utils::paths::{PathInputOptions, normalize_path};
use crate::utils::text::strip_bom;

/// `stripJsonComments`: strip `//` line comments and trailing commas from JSON, leaving string literals untouched.
pub fn strip_json_comments(input: &str) -> String {
    static COMMENTS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#""(?:\\[^\n\r\u{2028}\u{2029}]|[^"\\])*"|//[^\n]*"#).expect("valid regex")
    });
    static TRAILING_COMMAS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r#""(?:\\[^\n\r\u{{2028}}\u{{2029}}]|[^"\\])*"|,({}*[}}\]])"#,
            pi_durable_rs_js::REGEX_WHITESPACE
        ))
        .expect("valid regex")
    });
    let without_comments = COMMENTS.replace_all(input, |captures: &regex::Captures<'_>| {
        let m = &captures[0];
        if m.starts_with('"') {
            m.to_owned()
        } else {
            String::new()
        }
    });
    TRAILING_COMMAS
        .replace_all(
            &without_comments,
            |captures: &regex::Captures<'_>| match captures.get(1) {
                Some(tail) => tail.as_str().to_owned(),
                None => captures[0].to_owned(),
            },
        )
        .into_owned()
}

fn sampling_params_schema() -> Value {
    json!({ "type": "object", "patternProperties": { "^.*$": {} } })
}

fn sampling_params_by_thinking_level_schema() -> Value {
    json!({
        "description": "samplingParams per thinking level, merged over samplingParams.",
        "type": "object",
        "properties": {
            "off": sampling_params_schema(),
            "minimal": sampling_params_schema(),
            "low": sampling_params_schema(),
            "medium": sampling_params_schema(),
            "high": sampling_params_schema(),
            "xhigh": sampling_params_schema(),
            "max": sampling_params_schema(),
        }
    })
}

fn sampling_params_field_schema() -> Value {
    json!({
        "description": "Fields merged into every request body. Applies only to OpenAI-compatible APIs.",
        "type": "object",
        "patternProperties": { "^.*$": {} }
    })
}

fn headers_schema() -> Value {
    json!({
        "description": "Request headers. Values resolve like apiKey.",
        "type": "object",
        "patternProperties": { "^.*$": { "type": "string" } }
    })
}

/// Model fields shared by models entries and modelOverrides entries. Defaults apply only to models entries.
mod model_field_descriptions {
    pub const NAME: &str = "Display name, also matched by --model patterns.";
    pub const REASONING: &str = "Whether the model supports thinking.";
    pub const CONTEXT_WINDOW: &str = "Context window in tokens.";
    pub const MAX_TOKENS: &str = "Maximum output tokens.";
    pub const OUTPUT: &str =
        "Output modalities. Must include \"image\"; \"text\" means the model can also return text.";
}

/// An image model's output modalities, with the default a models entry fills in.
fn model_output_schema(with_default: bool) -> Value {
    let mut schema = json!({
        "type": "array",
        "items": {
            "anyOf": [
                { "const": "text", "type": "string" },
                { "const": "image", "type": "string" },
            ]
        },
        "contains": { "const": "image", "type": "string" },
        "description": model_field_descriptions::OUTPUT,
    });
    if with_default {
        schema["default"] = json!(["image"]);
    }
    schema
}

/// The schema of a models entry: its `type` field, the ID and name every entry has, its api, then `rest`.
fn model_definition_object(
    type_schema: Value,
    api_schema: Value,
    rest: Value,
    required: &[&str],
) -> Value {
    let mut properties = JsonObject::new();
    properties.insert("type".to_owned(), type_schema);
    properties.insert(
        "id".to_owned(),
        json!({ "type": "string", "minLength": 1, "description": "Model ID sent to the API." }),
    );
    properties.insert(
        "name".to_owned(),
        json!({ "type": "string", "minLength": 1, "description": model_field_descriptions::NAME }),
    );
    properties.insert("api".to_owned(), api_schema);
    // The other fields every models entry has, whatever its type.
    properties.insert(
        "baseUrl".to_owned(),
        json!({ "type": "string", "minLength": 1, "description": "Overrides the provider baseUrl." }),
    );
    properties.insert(
        "input".to_owned(),
        json!({ "type": "array", "items": *MODEL_INPUT_MODALITY_SCHEMA, "default": ["text"] }),
    );
    properties.insert("inputLimits".to_owned(), MODEL_INPUT_LIMITS_SCHEMA.clone());
    properties.insert("cost".to_owned(), MODEL_COST_SCHEMA.clone());
    properties.insert("headers".to_owned(), headers_schema());
    if let Value::Object(rest) = rest {
        properties.extend(rest);
    }
    json!({ "type": "object", "properties": properties, "required": required })
}

/// The api of image and classifier entries: the provider api describes its chat models.
fn non_chat_api_schema() -> Value {
    json!({
        "type": "string",
        "minLength": 1,
        "description": "API for this model. Required unless the entry replaces the provider's model of the same type and ID, whose api it then keeps; the provider api applies to chat models only."
    })
}

fn chat_model_definition_schema() -> Value {
    use model_field_descriptions as d;
    model_definition_object(
        json!({ "const": "chat", "type": "string", "default": "chat", "description": "A chat model." }),
        json!({ "type": "string", "minLength": 1, "description": "Overrides the provider api." }),
        json!({
            "reasoning": { "type": "boolean", "default": false, "description": d::REASONING },
            "thinkingLevelMap": *THINKING_LEVEL_MAP_SCHEMA,
            "promptCache": *MODEL_PROMPT_CACHE_SCHEMA,
            "contextWindow": {
                "type": "number", "exclusiveMinimum": 0, "default": 128000, "description": d::CONTEXT_WINDOW
            },
            "maxTokens": {
                "type": "number", "exclusiveMinimum": 0, "default": 16384, "description": d::MAX_TOKENS
            },
            "samplingParams": sampling_params_field_schema(),
            "samplingParamsByThinkingLevel": sampling_params_by_thinking_level_schema(),
            "compat": *PROVIDER_COMPAT_SCHEMA,
        }),
        &["id"],
    )
}

fn image_model_definition_schema() -> Value {
    model_definition_object(
        json!({ "const": "image", "type": "string", "description": "An image generation model." }),
        non_chat_api_schema(),
        json!({ "output": model_output_schema(true) }),
        &["type", "id"],
    )
}

fn classifier_model_definition_schema() -> Value {
    model_definition_object(
        json!({ "const": "classifier", "type": "string", "description": "A decision model." }),
        non_chat_api_schema(),
        json!({
            "contextWindow": {
                "type": "number", "exclusiveMinimum": 0, "description": model_field_descriptions::CONTEXT_WINDOW
            },
            "compat": *SYSTEM_ONE_COMPAT_SCHEMA,
        }),
        &["type", "id", "contextWindow"],
    )
}

fn model_definition_schema() -> Value {
    json!({
        "anyOf": [
            chat_model_definition_schema(),
            image_model_definition_schema(),
            classifier_model_definition_schema(),
        ]
    })
}

/// The schema of a model override: the fields every model type has, with `rest` among them in its place.
fn model_override_object(rest: Value) -> Value {
    use model_field_descriptions as d;
    let mut properties = JsonObject::new();
    properties.insert(
        "name".to_owned(),
        json!({ "type": "string", "minLength": 1, "description": d::NAME }),
    );
    properties.insert(
        "input".to_owned(),
        json!({ "type": "array", "items": *MODEL_INPUT_MODALITY_SCHEMA }),
    );
    properties.insert("inputLimits".to_owned(), MODEL_INPUT_LIMITS_SCHEMA.clone());
    properties.insert("cost".to_owned(), PARTIAL_MODEL_COST_SCHEMA.clone());
    properties.insert("headers".to_owned(), headers_schema());
    if let Value::Object(rest) = rest {
        properties.extend(rest);
    }
    json!({ "type": "object", "properties": properties })
}

fn model_override_schema() -> Value {
    use model_field_descriptions as d;
    json!({
        "type": "object",
        "properties": {
            "name": { "type": "string", "minLength": 1, "description": d::NAME },
            "reasoning": { "type": "boolean", "description": d::REASONING },
            "thinkingLevelMap": *THINKING_LEVEL_MAP_SCHEMA,
            "input": { "type": "array", "items": *MODEL_INPUT_MODALITY_SCHEMA },
            "inputLimits": *MODEL_INPUT_LIMITS_SCHEMA,
            "cost": *PARTIAL_MODEL_COST_SCHEMA,
            "promptCache": *MODEL_PROMPT_CACHE_SCHEMA,
            "contextWindow": { "type": "number", "exclusiveMinimum": 0, "description": d::CONTEXT_WINDOW },
            "maxTokens": { "type": "number", "exclusiveMinimum": 0, "description": d::MAX_TOKENS },
            "samplingParams": sampling_params_field_schema(),
            "samplingParamsByThinkingLevel": sampling_params_by_thinking_level_schema(),
            "headers": headers_schema(),
            "compat": *PROVIDER_COMPAT_SCHEMA,
        }
    })
}

fn image_model_override_schema() -> Value {
    model_override_object(json!({ "output": model_output_schema(false) }))
}

fn classifier_model_override_schema() -> Value {
    model_override_object(json!({
        "contextWindow": {
            "type": "number", "exclusiveMinimum": 0, "description": model_field_descriptions::CONTEXT_WINDOW
        },
        "compat": *SYSTEM_ONE_COMPAT_SCHEMA,
    }))
}

/// The schema of a provider: its own fields, then `models` and the model override maps.
fn provider_object(models_schema: Value) -> Value {
    json!({
        "type": "object",
        "properties": {
            "name": { "type": "string", "minLength": 1, "description": "Display name." },
            "baseUrl": {
                "type": "string",
                "minLength": 1,
                "description": "API base URL. Also applies to the provider's built-in models."
            },
            "apiKey": {
                "type": "string",
                "minLength": 1,
                "description": "Literal key, \"$NAME\" environment interpolation, or \"!command\" output."
            },
            "api": {
                "type": "string",
                "minLength": 1,
                "description": "API for the provider's chat models, such as \"openai-completions\", \"openai-responses\", \"anthropic-messages\", or \"google-generative-ai\"."
            },
            "oauth": { "const": "radius", "type": "string", "description": "OAuth login flow. Requires baseUrl." },
            "headers": headers_schema(),
            "compat": *PROVIDER_COMPAT_SCHEMA,
            "authHeader": {
                "type": "boolean",
                "default": false,
                "description": "Whether to send the resolved API key as Authorization: Bearer."
            },
            "models": models_schema,
            "modelOverrides": { "type": "object", "patternProperties": { "^.*$": model_override_schema() } },
            "imageModelOverrides": {
                "type": "object",
                "patternProperties": { "^.*$": image_model_override_schema() }
            },
            "classifierModelOverrides": {
                "type": "object",
                "patternProperties": { "^.*$": classifier_model_override_schema() }
            },
        }
    })
}

fn provider_config_schema() -> Value {
    provider_object(json!({ "type": "array", "items": model_definition_schema() }))
}

fn models_config_object(provider_schema: Value) -> Value {
    json!({
        "type": "object",
        "properties": {
            "$schema": { "type": "string" },
            "providers": { "type": "object", "patternProperties": { "^.*$": provider_schema } },
        },
        "required": ["providers"]
    })
}

/// `ModelsConfigSchema`.
pub static MODELS_CONFIG_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| models_config_object(provider_config_schema()));

/// models.json with its models entries left open. Each entry matches one of three schemas; errors are reported
/// against the one its `type` selects, not against all three.
fn models_config_shape_schema() -> Value {
    models_config_object(provider_object(json!({ "type": "array", "items": {} })))
}

/// The schemas of models entries, one per model type.
pub struct ModelsJsonModelSchemas {
    pub chat: Value,
    pub image: Value,
    pub classifier: Value,
}

/// Entry schemas rendered into docs/models-configuration.md.
pub struct ModelsJsonSchemas {
    pub provider: Value,
    pub models: ModelsJsonModelSchemas,
    pub model_override: Value,
    pub image_model_override: Value,
    pub classifier_model_override: Value,
}

/// `ModelsJsonSchemas`.
pub static MODELS_JSON_SCHEMAS: LazyLock<ModelsJsonSchemas> = LazyLock::new(|| ModelsJsonSchemas {
    provider: provider_config_schema(),
    models: ModelsJsonModelSchemas {
        chat: chat_model_definition_schema(),
        image: image_model_definition_schema(),
        classifier: classifier_model_definition_schema(),
    },
    model_override: model_override_schema(),
    image_model_override: image_model_override_schema(),
    classifier_model_override: classifier_model_override_schema(),
});

/// `ModelCostSchema` with every field optional (`Partial<ModelCost>`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartialModelCost {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_output: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tiers: Option<Vec<ModelCostTier>>,
}

/// A models entry of a chat model, the default type.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonChatModel {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r#type: Option<ChatModelType>,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<ModelCost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level_map: Option<ThinkingLevelMap>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<ModelPromptCache>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params: Option<SamplingParams>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params_by_thinking_level: Option<SamplingParamsByThinkingLevel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

/// A models entry of an image generation model.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonImageModel {
    pub r#type: ImageModelType,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<ModelCost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Vec<ImageModelOutput>>,
}

/// A models entry of a decision model.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonClassifierModel {
    pub r#type: ClassifierModelType,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<ModelCost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    pub context_window: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

/// `Static<typeof ModelDefinitionSchema>`: a models entry, of the type its `type` field names.
#[expect(
    clippy::large_enum_variant,
    reason = "models entries are read once per load, as a list"
)]
#[derive(Clone, Debug, PartialEq)]
pub enum ModelsJsonModel {
    Chat(ModelsJsonChatModel),
    Image(ModelsJsonImageModel),
    Classifier(ModelsJsonClassifierModel),
}

impl ModelsJsonModel {
    /// The entry's type; an entry without `type` is a chat model.
    pub fn model_type(&self) -> ModelType {
        match self {
            ModelsJsonModel::Chat(_) => ModelType::Chat,
            ModelsJsonModel::Image(_) => ModelType::Image,
            ModelsJsonModel::Classifier(_) => ModelType::Classifier,
        }
    }

    pub fn id(&self) -> &str {
        match self {
            ModelsJsonModel::Chat(model) => &model.id,
            ModelsJsonModel::Image(model) => &model.id,
            ModelsJsonModel::Classifier(model) => &model.id,
        }
    }

    pub fn api(&self) -> Option<&str> {
        match self {
            ModelsJsonModel::Chat(model) => model.api.as_deref(),
            ModelsJsonModel::Image(model) => model.api.as_deref(),
            ModelsJsonModel::Classifier(model) => model.api.as_deref(),
        }
    }

    pub fn base_url(&self) -> Option<&str> {
        match self {
            ModelsJsonModel::Chat(model) => model.base_url.as_deref(),
            ModelsJsonModel::Image(model) => model.base_url.as_deref(),
            ModelsJsonModel::Classifier(model) => model.base_url.as_deref(),
        }
    }

    pub fn headers(&self) -> Option<&IndexMap<String, String>> {
        match self {
            ModelsJsonModel::Chat(model) => model.headers.as_ref(),
            ModelsJsonModel::Image(model) => model.headers.as_ref(),
            ModelsJsonModel::Classifier(model) => model.headers.as_ref(),
        }
    }
}

impl Serialize for ModelsJsonModel {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            ModelsJsonModel::Chat(model) => model.serialize(serializer),
            ModelsJsonModel::Image(model) => model.serialize(serializer),
            ModelsJsonModel::Classifier(model) => model.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ModelsJsonModel {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<ModelsJsonModel, D::Error> {
        use serde::de::Error as _;
        let value = Value::deserialize(deserializer)?;
        let result = match value.get("type") {
            None => pi_durable_rs_js::from_value(value).map(ModelsJsonModel::Chat),
            Some(Value::String(r#type)) => match r#type.as_str() {
                "chat" => pi_durable_rs_js::from_value(value).map(ModelsJsonModel::Chat),
                "image" => pi_durable_rs_js::from_value(value).map(ModelsJsonModel::Image),
                "classifier" => {
                    pi_durable_rs_js::from_value(value).map(ModelsJsonModel::Classifier)
                }
                other => return Err(D::Error::custom(format!("unknown model type {other:?}"))),
            },
            Some(other) => return Err(D::Error::custom(format!("unknown model type {other}"))),
        };
        result.map_err(D::Error::custom)
    }
}

/// `Static<typeof ModelOverrideSchema>`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonModelOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level_map: Option<ThinkingLevelMap>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<PartialModelCost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<ModelPromptCache>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params: Option<SamplingParams>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling_params_by_thinking_level: Option<SamplingParamsByThinkingLevel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

/// `Static<typeof ImageModelOverrideSchema>`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonImageModelOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<PartialModelCost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Vec<ImageModelOutput>>,
}

/// `Static<typeof ClassifierModelOverrideSchema>`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonClassifierModelOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<PartialModelCost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
}

/// The `oauth` field of a provider: `Type.Literal("radius")`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelsJsonOAuth {
    Radius,
}

/// `Static<typeof ProviderConfigSchema>`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonProvider {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth: Option<ModelsJsonOAuth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<IndexMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat: Option<JsonObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_header: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<ModelsJsonModel>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_overrides: Option<IndexMap<String, ModelsJsonModelOverride>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_model_overrides: Option<IndexMap<String, ModelsJsonImageModelOverride>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub classifier_model_overrides: Option<IndexMap<String, ModelsJsonClassifierModelOverride>>,
}

/// The schema errors of a models.json value, one line each. Runs only for a file that failed validation.
fn models_config_errors(value: &Value) -> Vec<String> {
    let mut lines: Vec<String> = typebox_errors::errors(&models_config_shape_schema(), value)
        .iter()
        .map(format_validation_error)
        .collect();
    // The value failed validation, so any part of it may be malformed: walk only what is there.
    let Some(Value::Object(providers)) = value.get("providers") else {
        return lines;
    };
    for (provider_id, provider) in providers {
        let Some(Value::Array(models)) = provider.get("models") else {
            continue;
        };
        let path = format!(
            "/providers/{}/models",
            provider_id.replace('~', "~0").replace('/', "~1")
        );
        for (index, entry) in models.iter().enumerate() {
            lines.extend(model_entry_errors(entry, &format!("{path}/{index}")));
        }
    }
    lines
}

fn format_validation_error(error: &TypeBoxError) -> String {
    format!("  - {}: {}", format_validation_path(error), error.message)
}

/// The errors of one models entry against the schema its `type` (omitted: chat) selects.
fn model_entry_errors(entry: &Value, path: &str) -> Vec<String> {
    let schema = match entry.get("type") {
        None => chat_model_definition_schema(),
        Some(Value::String(r#type)) if r#type == "chat" => chat_model_definition_schema(),
        Some(Value::String(r#type)) if r#type == "image" => image_model_definition_schema(),
        Some(Value::String(r#type)) if r#type == "classifier" => {
            classifier_model_definition_schema()
        }
        Some(_) => {
            return vec![format!(
                "  - {}.type: must be \"chat\", \"image\" or \"classifier\"",
                path.strip_prefix('/').unwrap_or(path).replace('/', ".")
            )];
        }
    };
    typebox_errors::errors(&schema, entry)
        .into_iter()
        .map(|error| {
            format_validation_error(&TypeBoxError {
                instance_path: format!("{path}{}", error.instance_path),
                ..error
            })
        })
        .collect()
}

fn format_validation_path(error: &TypeBoxError) -> String {
    if error.keyword == "required"
        && let Some(Value::Array(required_properties)) = error.params.get("requiredProperties")
        && let Some(Value::String(required_property)) = required_properties.first()
        && !required_property.is_empty()
    {
        let base_path = error
            .instance_path
            .strip_prefix('/')
            .unwrap_or(&error.instance_path)
            .replace('/', ".");
        return if base_path.is_empty() {
            required_property.clone()
        } else {
            format!("{base_path}.{required_property}")
        };
    }
    let path = error
        .instance_path
        .strip_prefix('/')
        .unwrap_or(&error.instance_path)
        .replace('/', ".");
    if path.is_empty() {
        "root".to_owned()
    } else {
        path
    }
}

/// `readFile(path, "utf-8")` of node:fs/promises, with Node's error: opening names the path (`ENOENT: no such file or
/// directory, open '<path>'`), reading does not (`EISDIR: illegal operation on a directory, read`, for a directory,
/// which opens).
async fn read_file(path: &str) -> Result<String, ErrnoException> {
    use tokio::io::AsyncReadExt;

    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|error| ErrnoException::from_io(&error, "open", path))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .await
        .map_err(|error| ErrnoException::from_io_syscall(&error, "read"))?;
    // Node decodes invalid UTF-8 with replacement characters.
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// One immutable load of models.json.
#[derive(Clone, Debug, Default)]
pub struct ModelConfig {
    providers: IndexMap<String, Arc<ModelsJsonProvider>>,
    error: Option<String>,
}

impl ModelConfig {
    fn new(providers: IndexMap<String, Arc<ModelsJsonProvider>>, error: Option<String>) -> Self {
        Self { providers, error }
    }

    pub async fn load(models_json_path: Option<&str>) -> ModelConfig {
        let Some(models_json_path) = models_json_path.filter(|path| !path.is_empty()) else {
            return ModelConfig::new(IndexMap::new(), None);
        };
        let path = match normalize_path(models_json_path, &PathInputOptions::default()) {
            Ok(path) => path,
            Err(error) => {
                return ModelConfig::new(
                    IndexMap::new(),
                    Some(format!(
                        "Failed to load models.json: {error}\n\nFile: {models_json_path}"
                    )),
                );
            }
        };
        let content = match read_file(&path).await {
            Ok(content) => content,
            Err(error) => {
                if error.code.as_deref() == Some("ENOENT") {
                    return ModelConfig::new(IndexMap::new(), None);
                }
                return ModelConfig::new(
                    IndexMap::new(),
                    Some(format!(
                        "Failed to load models.json: {error}\n\nFile: {path}"
                    )),
                );
            }
        };

        let parsed = match pi_durable_rs_js::json_parse(&strip_json_comments(strip_bom(&content))) {
            Ok(parsed) => parsed,
            Err(error) => {
                return ModelConfig::new(
                    IndexMap::new(),
                    Some(format!(
                        "Failed to parse models.json: {error}\n\nFile: {path}"
                    )),
                );
            }
        };

        if !typebox_errors::check(&MODELS_CONFIG_SCHEMA, &parsed) {
            let errors = models_config_errors(&parsed).join("\n");
            let errors = if errors.is_empty() {
                "Unknown schema error".to_owned()
            } else {
                errors
            };
            return ModelConfig::new(
                IndexMap::new(),
                Some(format!(
                    "Invalid models.json schema:\n{errors}\n\nFile: {path}"
                )),
            );
        }

        let mut providers = IndexMap::new();
        if let Some(Value::Object(entries)) = parsed.get("providers") {
            for (provider_id, provider) in entries {
                match pi_durable_rs_js::from_value::<ModelsJsonProvider>(provider.clone()) {
                    Ok(provider) => {
                        providers.insert(provider_id.clone(), Arc::new(provider));
                    }
                    Err(error) => {
                        // The schema accepted the document, so this is a value the Rust types cannot hold.
                        return ModelConfig::new(
                            IndexMap::new(),
                            Some(format!(
                                "Invalid models.json schema:\n  - providers.{provider_id}: {error}\n\nFile: {path}"
                            )),
                        );
                    }
                }
            }
        }
        ModelConfig::new(providers, None)
    }

    pub fn get_provider(&self, provider_id: &str) -> Option<&Arc<ModelsJsonProvider>> {
        self.providers.get(provider_id)
    }

    pub fn get_provider_ids(&self) -> Vec<String> {
        self.providers.keys().cloned().collect()
    }

    pub fn get_error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_comments_and_trailing_commas_outside_strings() {
        let input = "{\n  // comment\n  \"a\": \"x // y\",\n  \"b\": [1, 2,],\n  \"c\": \",}\",\n}";
        let stripped = strip_json_comments(input);
        let value = pi_durable_rs_js::json_parse(&stripped).unwrap();
        assert_eq!(value, json!({ "a": "x // y", "b": [1, 2], "c": ",}" }));
    }

    #[test]
    fn trailing_comma_white_space_is_javascripts() {
        // JavaScript's `\s` takes U+FEFF and not U+0085, unlike the `regex` crate's; expected values from Node 24.
        assert_eq!(
            strip_json_comments("{\"a\":1,\u{feff}}"),
            "{\"a\":1\u{feff}}"
        );
        assert_eq!(strip_json_comments("[1,\u{85}]"), "[1,\u{85}]");
    }

    #[tokio::test]
    async fn loads_providers_and_reports_errors() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.json");
        let config = ModelConfig::load(Some(missing.to_str().unwrap())).await;
        assert!(config.get_error().is_none());
        assert!(config.get_provider_ids().is_empty());
        assert!(ModelConfig::load(None).await.get_error().is_none());

        let path = dir.path().join("models.json");
        std::fs::write(
            &path,
            "\u{feff}{\n // local\n \"providers\": {\n  \"local\": {\n   \"baseUrl\": \"http://localhost:1234/v1\",\n   \"api\": \"openai-completions\",\n   \"models\": [{ \"id\": \"m\", \"contextWindow\": 1000 }],\n  },\n  \"other\": { \"apiKey\": \"$KEY\" }\n }\n}",
        )
        .unwrap();
        let config = ModelConfig::load(Some(path.to_str().unwrap())).await;
        assert_eq!(config.get_error(), None);
        assert_eq!(config.get_provider_ids(), ["local", "other"]);
        let local = config.get_provider("local").unwrap();
        assert_eq!(local.base_url.as_deref(), Some("http://localhost:1234/v1"));
        let models = local.models.as_ref().unwrap();
        let ModelsJsonModel::Chat(model) = &models[0] else {
            panic!("expected a chat model, got {:?}", models[0]);
        };
        assert_eq!(model.id, "m");
        assert_eq!(model.context_window, Some(1000.0));

        std::fs::write(
            &path,
            "{ \"providers\": { \"x\": { \"models\": [{ \"contextWindow\": 0 }] } } }",
        )
        .unwrap();
        let config = ModelConfig::load(Some(path.to_str().unwrap())).await;
        let error = config.get_error().unwrap();
        assert!(
            error.starts_with("Invalid models.json schema:\n"),
            "{error}"
        );
        assert!(error.contains("providers.x.models.0.id"), "{error}");
        assert!(
            error.contains("providers.x.models.0.contextWindow"),
            "{error}"
        );
        assert!(error.ends_with(&format!("\n\nFile: {}", path.to_str().unwrap())));
        assert!(config.get_provider_ids().is_empty());

        std::fs::write(&path, "{ nope").unwrap();
        let config = ModelConfig::load(Some(path.to_str().unwrap())).await;
        assert!(
            config
                .get_error()
                .unwrap()
                .starts_with("Failed to parse models.json: ")
        );

        let config = ModelConfig::load(Some(dir.path().to_str().unwrap())).await;
        assert_eq!(
            config.get_error().unwrap(),
            format!(
                "Failed to load models.json: EISDIR: illegal operation on a directory, read\n\nFile: {}",
                dir.path().to_str().unwrap()
            )
        );
    }

    #[tokio::test]
    async fn reports_models_errors_against_the_schema_of_the_entry_s_type_next_to_other_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        std::fs::write(
            &path,
            pi_durable_rs_js::stringify(&json!({
                "providers": {
                    "local": {
                        "models": [
                            { "type": "classifier", "id": "jev", "api": "typesafe-system-one" },
                            { "type": "video", "id": "clip" },
                            { "type": null, "id": "nothing" },
                        ],
                        "classifierModelOverrides": { "jev-latest": { "contextWindow": 0 } },
                    },
                },
            })),
        )
        .unwrap();
        let config = ModelConfig::load(Some(path.to_str().unwrap())).await;
        let error = config.get_error().unwrap_or_default();
        assert!(
            error.contains("providers.local.models.0.contextWindow"),
            "{error}"
        );
        assert!(
            error.contains(
                "providers.local.models.1.type: must be \"chat\", \"image\" or \"classifier\""
            ),
            "{error}"
        );
        assert!(
            error.contains(
                "providers.local.models.2.type: must be \"chat\", \"image\" or \"classifier\""
            ),
            "{error}"
        );
        assert!(
            error.contains("providers.local.classifierModelOverrides.jev-latest.contextWindow"),
            "{error}"
        );
        // Errors of the other types' schemas would only confuse.
        assert!(!error.contains("anyOf"), "{error}");
        assert!(!error.contains("constant"), "{error}");
    }

    /// Loads a models.json with the given content from a temporary directory.
    async fn load_models_json(content: serde_json::Value) -> ModelConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.json");
        std::fs::write(&path, pi_durable_rs_js::stringify(&content)).unwrap();
        ModelConfig::load(Some(path.to_str().unwrap())).await
    }

    fn gemini_provider(compat: serde_json::Value) -> serde_json::Value {
        json!({
            "providers": {
                "gemini": {
                    "baseUrl": "https://example.invalid/v1beta",
                    "api": "google-generative-ai",
                    "apiKey": "key",
                    "models": [{ "id": "gemini-helium", "compat": compat }],
                },
            },
        })
    }

    #[tokio::test]
    async fn accepts_the_gemini_api_flags_on_a_google_model() {
        let config = load_models_json(gemini_provider(
            json!({ "thinkingConfig": "level", "requiresToolCallId": true, "supportsStrictMode": true }),
        ))
        .await;
        assert_eq!(config.get_error(), None);
    }

    #[tokio::test]
    async fn rejects_an_unknown_gemini_thinking_config() {
        let config = load_models_json(gemini_provider(json!({ "thinkingConfig": "tokens" }))).await;
        let error = config.get_error().unwrap_or_default();
        assert!(
            error.contains("providers.gemini.models.0.compat.thinkingConfig"),
            "{error}"
        );
    }
}
