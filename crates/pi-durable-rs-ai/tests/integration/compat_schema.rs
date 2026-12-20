use pi_durable_rs_ai::providers::compat_schema::{
    ANTHROPIC_MESSAGES_COMPAT_SCHEMA, BEDROCK_COMPAT_SCHEMA, OPENAI_COMPLETIONS_COMPAT_SCHEMA,
    OPENAI_RESPONSES_COMPAT_SCHEMA, PROVIDER_COMPAT_SCHEMA, ProviderCompat,
};
use serde_json::{Map, Value, json};

/// The `default` annotation of each property of an object schema.
fn defaults(schema: &Value) -> Map<String, Value> {
    let properties = schema["properties"].as_object().expect("an object schema");
    properties
        .iter()
        .filter_map(|(name, property)| {
            property
                .get("default")
                .map(|default| (name.clone(), default.clone()))
        })
        .collect()
}

/// `toMatchObject` on a flat object: every expected key has the expected value.
fn assert_matches_object(actual: &Map<String, Value>, expected: Value) {
    for (key, value) in expected.as_object().expect("an object") {
        assert_eq!(actual.get(key), Some(value), "{key}");
    }
}

mod compatibility_schemas {
    use super::*;

    #[test]
    fn preserves_property_types_in_the_provider_superset() {
        // The compiler checks the fields' types.
        let compat = ProviderCompat::default();
        let supports_store: Option<bool> = compat.supports_store;
        assert_eq!(supports_store, None);
        use pi_durable_rs_ai::providers::compat_schema::SessionAffinityFormat;
        let format: Option<SessionAffinityFormat> = compat.session_affinity_format;
        assert_eq!(format, None);
        // The type is exactly "openai" | "openai-nosession" | "openrouter": the match is exhaustive.
        for format in [
            SessionAffinityFormat::Openai,
            SessionAffinityFormat::OpenaiNosession,
            SessionAffinityFormat::Openrouter,
        ] {
            let name = match format {
                SessionAffinityFormat::Openai => "openai",
                SessionAffinityFormat::OpenaiNosession => "openai-nosession",
                SessionAffinityFormat::Openrouter => "openrouter",
            };
            assert_eq!(serde_json::to_value(format).unwrap(), json!(name));
            let compat: ProviderCompat = serde_json::from_value(
                json!({ "sessionAffinityFormat": name, "supportsStore": true }),
            )
            .unwrap();
            assert_eq!(compat.session_affinity_format, Some(format));
            assert_eq!(compat.supports_store, Some(true));
        }
        assert!(
            serde_json::from_value::<ProviderCompat>(json!({ "sessionAffinityFormat": "other" }))
                .is_err()
        );
        assert!(
            serde_json::from_value::<ProviderCompat>(json!({ "supportsStore": "yes" })).is_err()
        );
    }

    #[test]
    fn preserves_api_specific_defaults() {
        let completions_defaults = defaults(&OPENAI_COMPLETIONS_COMPAT_SCHEMA);
        assert!(!completions_defaults.contains_key("thinkingFormat"));
        assert!(!completions_defaults.contains_key("supportsLongCacheRetention"));
        assert_matches_object(
            &defaults(&OPENAI_RESPONSES_COMPAT_SCHEMA),
            json!({ "supportsDeveloperRole": true }),
        );
        let anthropic_defaults = defaults(&ANTHROPIC_MESSAGES_COMPAT_SCHEMA);
        assert!(!anthropic_defaults.contains_key("sendSessionAffinityHeaders"));
        assert_matches_object(
            &anthropic_defaults,
            json!({ "supportsLongCacheRetention": true }),
        );
        assert_matches_object(
            &defaults(&BEDROCK_COMPAT_SCHEMA),
            json!({ "supportsStrictMode": false }),
        );
    }

    #[test]
    fn does_not_assign_api_specific_defaults_to_the_provider_superset() {
        let provider_defaults = defaults(&PROVIDER_COMPAT_SCHEMA);
        assert!(!provider_defaults.contains_key("supportsDeveloperRole"));
        assert!(!provider_defaults.contains_key("sendSessionAffinityHeaders"));
        assert!(!provider_defaults.contains_key("supportsLongCacheRetention"));
        assert!(!provider_defaults.contains_key("supportsStrictMode"));
    }
}

mod google_compat {
    use pi_durable_rs_ai::types::{GoogleCompat, GoogleThinkingConfig};
    use serde_json::json;

    #[test]
    fn reads_the_gemini_api_flags() {
        let compat: GoogleCompat = serde_json::from_value(
            json!({ "thinkingConfig": "budget", "requiresToolCallId": false, "supportsStrictMode": true }),
        )
        .unwrap();
        assert_eq!(
            compat,
            GoogleCompat {
                supports_strict_mode: Some(true),
                thinking_config: Some(GoogleThinkingConfig::Budget),
                requires_tool_call_id: Some(false),
            }
        );
    }

    #[test]
    fn rejects_an_unknown_thinking_config() {
        assert!(
            serde_json::from_value::<GoogleCompat>(json!({ "thinkingConfig": "tokens" })).is_err()
        );
    }
}
