//! When the built-in model data was generated, read from its manifest alone, so a host that registers providers one
//! at a time can tell whether a remote catalog is newer without `providers::all`. `providers::all` re-exports it.

use std::sync::LazyLock;

use chrono::DateTime;

/// `generatedAt` of crates/pi-durable-rs-ai/data/.manifest.json.
static MODEL_DATA_GENERATED_AT: LazyLock<Option<String>> = LazyLock::new(|| {
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../data/.manifest.json")).ok()?;
    manifest
        .get("generatedAt")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
});

/// Generation timestamp shared by all built-in provider catalogs.
pub fn get_builtin_model_data_generated_at() -> Option<f64> {
    let generated_at = MODEL_DATA_GENERATED_AT.as_deref()?;
    DateTime::parse_from_rfc3339(generated_at)
        .ok()
        .map(|time| time.timestamp_millis() as f64)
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

    #[test]
    fn reads_the_same_timestamp_through_all() {
        assert_eq!(
            crate::providers::all::get_builtin_model_data_generated_at(),
            get_builtin_model_data_generated_at()
        );
    }
}
