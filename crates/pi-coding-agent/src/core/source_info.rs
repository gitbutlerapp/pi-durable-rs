//! Port of packages/coding-agent/src/core/source-info.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `PathMetadata` comes from package-manager.ts, which is not ported (sync/paths.toml: rest of the coding agent).
//!   Its interface is defined here with the fields upstream declares.

use serde::{Deserialize, Serialize};

use crate::utils::paths::{canonicalize_path, get_path_comparison_key};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceScope {
    User,
    Project,
    Temporary,
}

impl SourceScope {
    pub fn as_str(self) -> &'static str {
        match self {
            SourceScope::User => "user",
            SourceScope::Project => "project",
            SourceScope::Temporary => "temporary",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceOrigin {
    #[serde(rename = "package")]
    Package,
    #[serde(rename = "top-level")]
    TopLevel,
}

/// `PathMetadata` from package-manager.ts (not ported).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PathMetadata {
    pub source: String,
    pub scope: SourceScope,
    pub origin: SourceOrigin,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changelog_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub package_root: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceInfo {
    pub path: String,
    pub source: String,
    pub scope: SourceScope,
    pub origin: SourceOrigin,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changelog_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcePackageIdentity {
    pub source: String,
    pub scope: SourceScope,
}

pub fn get_source_package_key(identity: &SourcePackageIdentity) -> String {
    pi_js::stringify(&serde_json::json!({
        "source": identity.source,
        "scope": identity.scope.as_str(),
    }))
}

/// Prefix of built-in tool and extension paths, such as `builtin:read` or `builtin:mcp`.
pub const BUILTIN_PATH_PREFIX: &str = "builtin:";

/// Source of a path that names no file: `builtin` for `builtin:<name>`, or the prefix of an
/// angle-bracket path such as `inline` for `<inline:name>`. Undefined for file paths.
pub fn get_synthetic_path_source(path: &str) -> Option<String> {
    if path.starts_with(BUILTIN_PATH_PREFIX) {
        return Some("builtin".to_owned());
    }
    if path.starts_with('<') && path.ends_with('>') {
        // `path.slice(1, -1)`, empty for "<>".
        let inner = path.get(1..path.len() - 1).unwrap_or("");
        let prefix = inner.split(':').next().unwrap_or("");
        return Some(if prefix.is_empty() {
            "temporary".to_owned()
        } else {
            prefix.to_owned()
        });
    }
    None
}

pub fn is_synthetic_path(path: &str) -> bool {
    path.starts_with(BUILTIN_PATH_PREFIX) || path.starts_with('<')
}

/// Key for deduplicating resource paths: synthetic paths as-is, file paths via realpath and platform casing.
pub fn get_resource_path_key(path: &str) -> String {
    if is_synthetic_path(path) {
        path.to_owned()
    } else {
        get_path_comparison_key(&canonicalize_path(path))
    }
}

pub fn create_source_info(path: &str, metadata: &PathMetadata) -> SourceInfo {
    SourceInfo {
        path: path.to_owned(),
        source: metadata.source.clone(),
        scope: metadata.scope,
        origin: metadata.origin,
        base_dir: metadata.base_dir.clone(),
        changelog_path: metadata
            .changelog_path
            .clone()
            .filter(|changelog_path| !changelog_path.is_empty()),
    }
}

/// The options of `createSyntheticSourceInfo`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyntheticSourceInfoOptions {
    pub source: String,
    pub scope: Option<SourceScope>,
    pub origin: Option<SourceOrigin>,
    pub base_dir: Option<String>,
    pub changelog_path: Option<String>,
}

pub fn create_synthetic_source_info(path: &str, options: SyntheticSourceInfoOptions) -> SourceInfo {
    SourceInfo {
        path: path.to_owned(),
        source: options.source,
        scope: options.scope.unwrap_or(SourceScope::Temporary),
        origin: options.origin.unwrap_or(SourceOrigin::TopLevel),
        base_dir: options.base_dir,
        changelog_path: options
            .changelog_path
            .filter(|changelog_path| !changelog_path.is_empty()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthetic_paths_and_keys() {
        assert_eq!(
            get_synthetic_path_source("builtin:read").as_deref(),
            Some("builtin")
        );
        assert_eq!(
            get_synthetic_path_source("<inline:x>").as_deref(),
            Some("inline")
        );
        assert_eq!(
            get_synthetic_path_source("<>").as_deref(),
            Some("temporary")
        );
        assert_eq!(get_synthetic_path_source("<").as_deref(), None);
        assert_eq!(get_synthetic_path_source("/a/b"), None);
        assert!(is_synthetic_path("<x"));
        assert_eq!(get_resource_path_key("<inline:x>"), "<inline:x>");
        assert_eq!(
            get_source_package_key(&SourcePackageIdentity {
                source: "npm:foo".to_owned(),
                scope: SourceScope::User,
            }),
            r#"{"source":"npm:foo","scope":"user"}"#
        );
    }

    #[test]
    fn synthetic_source_info_defaults() {
        let info = create_synthetic_source_info(
            "/a/SKILL.md",
            SyntheticSourceInfoOptions {
                source: "test".to_owned(),
                changelog_path: Some(String::new()),
                ..Default::default()
            },
        );
        assert_eq!(
            pi_js::to_string(&info).unwrap(),
            r#"{"path":"/a/SKILL.md","source":"test","scope":"temporary","origin":"top-level"}"#
        );
    }
}
