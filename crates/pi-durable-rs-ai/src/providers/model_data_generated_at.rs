//! `generatedAt` of the built-in model data's manifest.

use std::sync::LazyLock;

use chrono::DateTime;

static GENERATED_AT: LazyLock<f64> = LazyLock::new(|| {
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../data/.manifest.json"))
            .expect("data/.manifest.json is JSON");
    manifest
        .get("generatedAt")
        .and_then(serde_json::Value::as_str)
        .and_then(|generated_at| DateTime::parse_from_rfc3339(generated_at).ok())
        .map(|time| time.timestamp_millis() as f64)
        .expect("data/.manifest.json has an RFC 3339 generatedAt")
});

/// Milliseconds since the Unix epoch when the built-in model data was generated.
pub fn get_builtin_model_data_generated_at() -> Option<f64> {
    Some(*GENERATED_AT)
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn reads_the_generation_timestamp() {
        let generated_at = get_builtin_model_data_generated_at().unwrap();
        assert_eq!(
            generated_at,
            DateTime::parse_from_rfc3339("2026-12-15T09:02:51.116Z")
                .unwrap()
                .timestamp_millis() as f64
        );
    }
}
