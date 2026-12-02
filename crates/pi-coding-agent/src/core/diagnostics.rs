//! Port of packages/coding-agent/src/core/diagnostics.ts at upstream 0b251093e.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ResourceType {
    Extension,
    Skill,
    Prompt,
    Theme,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceCollision {
    pub resource_type: ResourceType,
    /// skill name, command/tool/flag name, prompt name, theme name
    pub name: String,
    pub winner_path: String,
    pub loser_path: String,
    /// e.g., "npm:foo", "git:...", "local"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub winner_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loser_source: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ResourceDiagnosticType {
    Warning,
    Error,
    Collision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceDiagnostic {
    #[serde(rename = "type")]
    pub r#type: ResourceDiagnosticType,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collision: Option<ResourceCollision>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_with_upstream_field_names() {
        let diagnostic = ResourceDiagnostic {
            r#type: ResourceDiagnosticType::Collision,
            message: "name \"a\" collision".to_owned(),
            path: Some("/b".to_owned()),
            collision: Some(ResourceCollision {
                resource_type: ResourceType::Skill,
                name: "a".to_owned(),
                winner_path: "/a".to_owned(),
                loser_path: "/b".to_owned(),
                winner_source: None,
                loser_source: None,
            }),
        };
        assert_eq!(
            pi_js::to_string(&diagnostic).unwrap(),
            r#"{"type":"collision","message":"name \"a\" collision","path":"/b","collision":{"resourceType":"skill","name":"a","winnerPath":"/a","loserPath":"/b"}}"#
        );
    }
}
