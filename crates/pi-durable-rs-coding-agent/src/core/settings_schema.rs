//! The types of the fields settings_manager.rs reads (`skills`, `defaultTools`, `extensions`, `packages`, `theme`,
//! `defaultModel`, `defaultProjectTrust`, `notices`, and the legacy fields its migration rewrites).
//!
//! Settings files are not validated (`additionalProperties: true`, and the manager casts what `JSON.parse` returns), so
//! [`Settings`] is the JSON object itself, in the key order of the file, and the getters in settings_manager.rs read
//! the fields they need from it. [`PackageSource`] is the JSON value of a `packages` entry for the same reason, held in
//! a `pi_durable_rs_js::DropDeep` since it may nest deeper than `Value`'s own drop fits on the stack.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// A `packages` entry: a source string, or an object with `source` and resource filters.
pub type PackageSource = pi_durable_rs_js::DropDeep<Value>;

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
    fn default_project_trust_serializes_as_typescript_literals() {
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
