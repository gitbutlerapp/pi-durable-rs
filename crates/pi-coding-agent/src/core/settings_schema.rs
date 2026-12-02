//! Port of packages/coding-agent/src/core/settings-schema.ts at upstream 0b251093e.
//!
//! Partly ported: the types of the fields settings_manager.rs reads (`skills`, `defaultTools`, `extensions`,
//! `packages`, `theme`, `defaultModel`, `defaultProjectTrust`, `notices`, and the legacy fields its migration
//! rewrites).
//!
//! Not ported: `SettingsSchema` and the TypeBox schemas of its members: they publish the settings JSON Schema and
//! give the TypeScript types; nothing validates a settings file against them.
//! Not ported: `CompactionModelOverride`, `CompactionSettings`, `BranchSummarySettings`, `ProviderRetrySettings`,
//! `RetrySettings`, `TerminalSettings`, `ImageSettings`, `ThinkingBudgetsSettings`, `MermaidRenderingMode`,
//! `MarkdownSettings`, `WarningSettings`, `NoticeSettings`, `CodemodeMode`, `CodemodeSettings`, `QuietStartup`,
//! `TransportSetting`, `SessionShareDestination`, `FullscreenExitOutput`, `TuiMode`, `CacheWarmingMode`: the
//! settings that use them have no ported getter.
//!
//! Deviations from upstream: settings files are not validated (`additionalProperties: true`, and the manager casts
//! what `JSON.parse` returns), so [`Settings`] is the JSON object itself, in the key order of the file, and the
//! getters in settings_manager.rs read the fields they need from it. [`PackageSource`] is the JSON value of a
//! `packages` entry for the same reason, held in a `pi_js::DropDeep` since it may nest deeper than `Value`'s own drop
//! fits on the stack.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// A `packages` entry: a source string, or an object with `source` and resource filters.
pub type PackageSource = pi_js::DropDeep<Value>;

/// Where project trust comes from when a project has no decision yet. Global setting only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DefaultProjectTrust {
    Ask,
    Always,
    Never,
}

impl DefaultProjectTrust {
    pub fn as_str(self) -> &'static str {
        match self {
            DefaultProjectTrust::Ask => "ask",
            DefaultProjectTrust::Always => "always",
            DefaultProjectTrust::Never => "never",
        }
    }
}

/// The contents of one settings file, or the merged settings: a JSON object.
pub type Settings = Map<String, Value>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_project_trust_serializes_as_upstream_literals() {
        for trust in [
            DefaultProjectTrust::Ask,
            DefaultProjectTrust::Always,
            DefaultProjectTrust::Never,
        ] {
            assert_eq!(
                serde_json::to_value(trust).unwrap(),
                Value::from(trust.as_str())
            );
        }
    }
}
