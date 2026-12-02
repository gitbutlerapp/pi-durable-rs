//! Port of packages/coding-agent/src/core/settings-defaults.ts at upstream 0b251093e.
//!
//! Partly ported: the defaults of the fields settings_manager.rs reads, `defaultProjectTrust` and `notices`.
//!
//! Not ported: the defaults of `transport`, `sessionShareDestination`, `steeringMode`, `followUpMode`, `compaction`,
//! `branchSummary`, `retry`, `hideThinkingBlock`, `quietStartup`, `collapseChangelog`, `enableAnalytics`,
//! `enableSkillCommands`, `terminal`, `images`, `doubleEscapeAction`, `treeFilterMode`, `editorPaddingX`,
//! `outputPad`, `autocompleteMaxVisible`, `markdown`, `warnings`, `codemode`, `cacheWarming`, `tuiMode` and the
//! `fullscreen*` settings: their getters are out of scope (PLAN.md section 2).
//!
//! Deviations from upstream: the `as const` object is a [`SettingsDefaults`] constant, and `notices` is a list of
//! `(key, default)` pairs in upstream's key order, since settings_manager.rs builds a JSON object from it.

use super::settings_schema::DefaultProjectTrust;

/// The part of `SETTINGS_DEFAULTS` that is ported.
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
    fn notices_default_to_hidden_in_upstream_key_order() {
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
