//! Port of packages/coding-agent/src/core/model-config.ts at upstream 0b251093e.
//!
//! Immutable, credential-blind models.json snapshot.
//!
//! Deviations:
//! - The TypeBox schemas are their JSON (`Type.Object` is `{ type: "object", properties, required }`, `Type.Record`
//!   with string keys is `patternProperties` `"^.*$"`), checked with pi-schema's port of TypeBox's checker and errors
//!   (`pi_schema::typebox_errors`) instead of `typebox/compile`, so the errors and their messages are TypeBox's. The
//!   static types (`Static<typeof ...>`) are serde structs.
//! - `stripJsonComments` comes from packages/coding-agent/src/utils/json.ts, which sync/paths.toml leaves out of the
//!   port; [`strip_json_comments`] below is that function. sync/paths.toml maps that function to this file, so the
//!   sync follows upstream's changes to it.
//! - `deepFreeze(structuredClone(provider))` is an `Arc` of an owned value: nothing can change it.
//! - A path `normalizePath` cannot convert (a malformed `file:` URL) makes upstream's `load` reject; here it is a
//!   load error (`Failed to load models.json: ...`).

use std::sync::{Arc, LazyLock};

use indexmap::IndexMap;
use pi_ai::types::{
    JsonObject, ModelCost, ModelCostTier, ModelInputLimits, ModelInputModality, ModelPromptCache,
    SamplingParams, SamplingParamsByThinkingLevel, ThinkingLevelMap,
};
use pi_schema::typebox_errors::{self, TypeBoxError};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::core::auth_storage::ErrnoException;
use crate::core::pi_ai_schemas::{
    MODEL_COST_SCHEMA, MODEL_INPUT_LIMITS_SCHEMA, MODEL_INPUT_MODALITY_SCHEMA,
    MODEL_PROMPT_CACHE_SCHEMA, PARTIAL_MODEL_COST_SCHEMA, PROVIDER_COMPAT_SCHEMA,
    THINKING_LEVEL_MAP_SCHEMA,
};
use crate::utils::paths::{PathInputOptions, normalize_path};
use crate::utils::text::strip_bom;

/// `stripJsonComments` of utils/json.ts: strip `//` line comments and trailing commas from JSON, leaving string
/// literals untouched.
pub fn strip_json_comments(input: &str) -> String {
    static COMMENTS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#""(?:\\[^\n\r\u{2028}\u{2029}]|[^"\\])*"|//[^\n]*"#).expect("valid regex")
    });
    static TRAILING_COMMAS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r#""(?:\\[^\n\r\u{{2028}}\u{{2029}}]|[^"\\])*"|,({}*[}}\]])"#,
            pi_js::REGEX_WHITESPACE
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
}

fn model_definition_schema() -> Value {
    use model_field_descriptions as d;
    json!({
        "type": "object",
        "properties": {
            "id": { "type": "string", "minLength": 1, "description": "Model ID sent to the API." },
            "name": { "type": "string", "minLength": 1, "description": d::NAME },
            "api": { "type": "string", "minLength": 1, "description": "Overrides the provider api." },
            "baseUrl": { "type": "string", "minLength": 1, "description": "Overrides the provider baseUrl." },
            "reasoning": { "type": "boolean", "default": false, "description": d::REASONING },
            "thinkingLevelMap": *THINKING_LEVEL_MAP_SCHEMA,
            "input": { "type": "array", "items": *MODEL_INPUT_MODALITY_SCHEMA, "default": ["text"] },
            "inputLimits": *MODEL_INPUT_LIMITS_SCHEMA,
            "cost": *MODEL_COST_SCHEMA,
            "promptCache": *MODEL_PROMPT_CACHE_SCHEMA,
            "contextWindow": {
                "type": "number", "exclusiveMinimum": 0, "default": 128000, "description": d::CONTEXT_WINDOW
            },
            "maxTokens": {
                "type": "number", "exclusiveMinimum": 0, "default": 16384, "description": d::MAX_TOKENS
            },
            "samplingParams": sampling_params_field_schema(),
            "samplingParamsByThinkingLevel": sampling_params_by_thinking_level_schema(),
            "headers": headers_schema(),
            "compat": *PROVIDER_COMPAT_SCHEMA,
        },
        "required": ["id"]
    })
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

fn provider_config_schema() -> Value {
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
                "description": "API for the provider's models, such as \"openai-completions\", \"openai-responses\", \"anthropic-messages\", or \"google-generative-ai\"."
            },
            "oauth": { "const": "radius", "type": "string", "description": "OAuth login flow. Requires baseUrl." },
            "headers": headers_schema(),
            "compat": *PROVIDER_COMPAT_SCHEMA,
            "authHeader": {
                "type": "boolean",
                "default": false,
                "description": "Whether to send the resolved API key as Authorization: Bearer."
            },
            "models": { "type": "array", "items": model_definition_schema() },
            "modelOverrides": { "type": "object", "patternProperties": { "^.*$": model_override_schema() } },
        }
    })
}

/// `ModelsConfigSchema`.
pub static MODELS_CONFIG_SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "type": "object",
        "properties": {
            "$schema": { "type": "string" },
            "providers": { "type": "object", "patternProperties": { "^.*$": provider_config_schema() } },
        },
        "required": ["providers"]
    })
});

/// Entry schemas rendered into docs/models-configuration.md.
pub struct ModelsJsonSchemas {
    pub provider: Value,
    pub model: Value,
    pub model_override: Value,
}

/// `ModelsJsonSchemas`.
pub static MODELS_JSON_SCHEMAS: LazyLock<ModelsJsonSchemas> = LazyLock::new(|| ModelsJsonSchemas {
    provider: provider_config_schema(),
    model: model_definition_schema(),
    model_override: model_override_schema(),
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

/// `Static<typeof ModelDefinitionSchema>`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsJsonModel {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_level_map: Option<ThinkingLevelMap>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<ModelInputModality>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_limits: Option<ModelInputLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<ModelCost>,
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

        let parsed = match pi_js::json_parse(&strip_json_comments(strip_bom(&content))) {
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
            let errors = typebox_errors::errors(&MODELS_CONFIG_SCHEMA, &parsed)
                .iter()
                .map(|error| format!("  - {}: {}", format_validation_path(error), error.message))
                .collect::<Vec<_>>()
                .join("\n");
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
                match pi_js::from_value::<ModelsJsonProvider>(provider.clone()) {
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
        let value = pi_js::json_parse(&stripped).unwrap();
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
        assert_eq!(models[0].id, "m");
        assert_eq!(models[0].context_window, Some(1000.0));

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

    const MODEL_CONFIG_MODULE: &str = "packages/coding-agent/src/core/model-config.ts";

    /// upstream's `(await ModelConfig.load(path)).getError()`.
    fn upstream_error(path: &str) -> Option<String> {
        let config = pi_oracle::Oracle::shared()
            .call(MODEL_CONFIG_MODULE, "ModelConfig.load", &[json!(path)])
            .expect("the oracle loads models.json");
        config
            .get("error")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    #[test]
    fn schema_is_upstream_typebox_json() {
        let upstream = pi_oracle::Oracle::shared()
            .call(MODEL_CONFIG_MODULE, "ModelsConfigSchema", &[])
            .unwrap();
        assert_eq!(*MODELS_CONFIG_SCHEMA, upstream);
        // The errors follow the order of `properties`, `patternProperties` and `anyOf`, so those must match too.
        fn property_orders(schema: &Value, path: &str, out: &mut Vec<String>) {
            match schema {
                Value::Object(object) => {
                    for (key, value) in object {
                        if key == "properties" || key == "patternProperties" {
                            let keys: Vec<&str> = value
                                .as_object()
                                .into_iter()
                                .flat_map(|map| map.keys().map(String::as_str))
                                .collect();
                            out.push(format!("{path}/{key}: {}", keys.join(",")));
                        }
                        property_orders(value, &format!("{path}/{key}"), out);
                    }
                }
                Value::Array(items) => {
                    for (index, item) in items.iter().enumerate() {
                        property_orders(item, &format!("{path}/{index}"), out);
                    }
                }
                _ => {}
            }
        }
        let (mut rust_orders, mut upstream_orders) = (Vec::new(), Vec::new());
        property_orders(&MODELS_CONFIG_SCHEMA, "", &mut rust_orders);
        property_orders(&upstream, "", &mut upstream_orders);
        rust_orders.sort();
        upstream_orders.sort();
        assert_eq!(rust_orders, upstream_orders);
    }

    /// Every message kind the models.json schema can produce, against upstream's text.
    #[tokio::test]
    async fn schema_errors_match_upstream() {
        let documents = [
            // required at the root, type of the root
            r#"{}"#,
            r#"[]"#,
            r#""text""#,
            r#"null"#,
            // type of a record, a record value, every leaf type
            r#"{ "providers": 1 }"#,
            r#"{ "providers": { "x": [] } }"#,
            r#"{ "$schema": 1, "providers": {} }"#,
            r#"{ "providers": { "x": { "name": 1, "baseUrl": "", "apiKey": "", "api": "", "authHeader": "no", "headers": { "a": 1 } } } }"#,
            // const
            r#"{ "providers": { "x": { "oauth": "other" } } }"#,
            r#"{ "providers": { "x": { "oauth": 5 } } }"#,
            // models: required, minLength, exclusiveMinimum, enum, items type, maxItems
            r#"{ "providers": { "x": { "models": [{ "contextWindow": 0, "maxTokens": -1 }, { "id": "" }, 3] } } }"#,
            r#"{ "providers": { "x": { "models": [{ "id": "m", "input": ["text", "video", 1], "reasoning": "yes" }] } } }"#,
            r#"{ "providers": { "x": { "models": { "id": "m" } } } }"#,
            // cost: required list, tiers
            r#"{ "providers": { "x": { "models": [{ "id": "m", "cost": {} }] } } }"#,
            r#"{ "providers": { "x": { "models": [{ "id": "m", "cost": { "input": 1, "output": 1, "cacheRead": 1, "cacheWrite": 1, "tiers": [{}] } }] } } }"#,
            // promptCache exclusiveMinimum, inputLimits minimum and maximum
            r#"{ "providers": { "x": { "models": [{ "id": "m", "promptCache": { "short": 0, "long": "x" } }] } } }"#,
            r#"{ "providers": { "x": { "models": [{ "id": "m", "inputLimits": { "maxRequestBytes": 0, "images": { "resize": { "jpegQuality": 101, "maxWidth": 0 }, "maxPerMessage": 0 } } }] } } }"#,
            // thinkingLevelMap: anyOf
            r#"{ "providers": { "x": { "models": [{ "id": "m", "thinkingLevelMap": { "off": 1, "high": null, "max": "x" } }] } } }"#,
            // modelOverrides
            r#"{ "providers": { "x": { "modelOverrides": { "m": { "name": "", "cost": { "input": "1" }, "contextWindow": 0, "thinkingLevelMap": { "low": false } } } } } }"#,
            r#"{ "providers": { "x": { "modelOverrides": { "m": 1, "n": { "input": "text" } } } } }"#,
            // compat
            r#"{ "providers": { "x": { "compat": 1 } } }"#,
            r#"{ "providers": { "x": { "compat": { "supportsStore": 1, "maxTokensField": "nope", "thinkingFormat": 3 } } } }"#,
            r#"{ "providers": { "x": { "models": [{ "id": "m", "compat": { "openRouterRouting": 1, "vercelGatewayRouting": { "only": 1 } } }] } } }"#,
            // more than eight errors
            r#"{ "providers": { "a": 1, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": 7, "h": 8, "i": 9, "10": 10, "2": 11 } }"#,
            // samplingParams and headers
            r#"{ "providers": { "x": { "models": [{ "id": "m", "samplingParams": [], "samplingParamsByThinkingLevel": { "off": 1 }, "headers": { "h": true } }] } } }"#,
            // valid
            r#"{ "providers": { "x": { "baseUrl": "http://localhost", "models": [{ "id": "m" }] } } }"#,
        ];
        let dir = tempfile::tempdir().unwrap();
        for (index, document) in documents.iter().enumerate() {
            let path = dir.path().join(format!("models-{index}.json"));
            std::fs::write(&path, document).unwrap();
            let path = path.to_str().unwrap().to_owned();
            let rust = ModelConfig::load(Some(&path)).await;
            let upstream = tokio::task::spawn_blocking({
                let path = path.clone();
                move || upstream_error(&path)
            })
            .await
            .unwrap();
            assert_eq!(
                rust.get_error(),
                upstream.as_deref(),
                "document: {document}"
            );
        }
    }
}
