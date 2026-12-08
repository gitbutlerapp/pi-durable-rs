//! The defaults of the fields settings_manager.rs reads, `defaultProjectTrust` and `notices`.
//!
//! [`SETTINGS_DEFAULTS`] is a [`SettingsDefaults`] constant, and `notices` is a list of `(key, default)` pairs in the
//! TypeScript pi's key order, since settings_manager.rs builds a JSON object from it.

use super::settings_schema::DefaultProjectTrust;

/// The defaults settings_manager.rs reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettingsDefaults {
    pub default_project_trust: DefaultProjectTrust,
    pub notices: &'static [(&'static str, bool)],
}

/// Runtime defaults shared by settings accessors and the published JSON Schema.
pub const SETTINGS_DEFAULTS: SettingsDefaults = SettingsDefaults {
    default_project_trust: DefaultProjectTrust::Ask,
    notices: &[
        ("cacheMisses", false),
        ("cacheWarming", false),
        ("compactionCosts", false),
        ("reasoningDrops", false),
    ],
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notices_default_to_hidden_in_typescript_key_order() {
        let keys: Vec<_> = SETTINGS_DEFAULTS
            .notices
            .iter()
            .map(|(key, _)| *key)
            .collect();
        assert_eq!(
            keys,
            [
                "cacheMisses",
                "cacheWarming",
                "compactionCosts",
                "reasoningDrops"
            ]
        );
        assert!(SETTINGS_DEFAULTS.notices.iter().all(|(_, shown)| !shown));
    }
}
