//! pi-ai's configuration schemas (built with pi-schema) as TypeBox schemas, for the coding agent's own TypeBox-built
//! configuration schemas (models.json, settings.json): the same JSON, typed for TypeBox's `Static`.
//!
//! - `Type.Unsafe<T>(schema)` only types a schema for TypeBox; the JSON is unchanged. Here each schema is its JSON
//!   value, and the Rust types (`ProviderCompat`, `ModelCost`, ...) live with pi-ai's schemas.

use std::sync::LazyLock;

use pi_durable_rs_ai::providers::compat_schema::{
    PROVIDER_COMPAT_SCHEMA as PROVIDER_COMPAT_JSON_SCHEMA,
    SYSTEM_ONE_COMPAT_SCHEMA as SYSTEM_ONE_COMPAT_JSON_SCHEMA,
};
use pi_durable_rs_ai::providers::model_schema::{
    MODEL_COST_SCHEMA as MODEL_COST_JSON_SCHEMA,
    MODEL_INPUT_LIMITS_SCHEMA as MODEL_INPUT_LIMITS_JSON_SCHEMA,
    MODEL_INPUT_MODALITY_SCHEMA as MODEL_INPUT_MODALITY_JSON_SCHEMA,
    MODEL_PROMPT_CACHE_SCHEMA as MODEL_PROMPT_CACHE_JSON_SCHEMA,
    MODEL_THINKING_LEVEL_SCHEMA as MODEL_THINKING_LEVEL_JSON_SCHEMA,
    THINKING_LEVEL_MAP_SCHEMA as THINKING_LEVEL_MAP_JSON_SCHEMA,
};
use serde_json::Value;

pub static PROVIDER_COMPAT_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| PROVIDER_COMPAT_JSON_SCHEMA.as_value().clone());
pub static SYSTEM_ONE_COMPAT_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| SYSTEM_ONE_COMPAT_JSON_SCHEMA.as_value().clone());
pub static MODEL_COST_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| MODEL_COST_JSON_SCHEMA.as_value().clone());
pub static MODEL_INPUT_LIMITS_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| MODEL_INPUT_LIMITS_JSON_SCHEMA.as_value().clone());
pub static MODEL_INPUT_MODALITY_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| MODEL_INPUT_MODALITY_JSON_SCHEMA.as_value().clone());
pub static MODEL_PROMPT_CACHE_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| MODEL_PROMPT_CACHE_JSON_SCHEMA.as_value().clone());
pub static MODEL_THINKING_LEVEL_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| MODEL_THINKING_LEVEL_JSON_SCHEMA.as_value().clone());
pub static THINKING_LEVEL_MAP_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| THINKING_LEVEL_MAP_JSON_SCHEMA.as_value().clone());

/// `ModelCostSchema` with every field optional, for model overrides that change some of the rates.
pub static PARTIAL_MODEL_COST_SCHEMA: LazyLock<Value> =
    LazyLock::new(|| without_required(MODEL_COST_JSON_SCHEMA.as_value()));

fn without_required(schema: &Value) -> Value {
    let mut rest = schema.clone();
    if let Value::Object(object) = &mut rest {
        object.shift_remove("required");
    }
    rest
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_cost_schema_drops_only_required() {
        let full = MODEL_COST_SCHEMA.as_object().unwrap();
        let partial = PARTIAL_MODEL_COST_SCHEMA.as_object().unwrap();
        assert!(full.contains_key("required"));
        assert!(!partial.contains_key("required"));
        assert_eq!(full.len(), partial.len() + 1);
        assert_eq!(full["properties"], partial["properties"]);
    }

    #[test]
    fn schemas_are_pi_ai_json() {
        assert_eq!(
            *PROVIDER_COMPAT_SCHEMA,
            PROVIDER_COMPAT_JSON_SCHEMA.as_value().clone()
        );
        assert_eq!(
            MODEL_INPUT_MODALITY_SCHEMA["enum"],
            serde_json::json!(["text", "image"])
        );
    }
}
