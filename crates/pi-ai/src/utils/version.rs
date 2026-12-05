//! Port of packages/ai/src/utils/version.ts at upstream 867444aa6.

// The @earendil-works/pi-ai package version. scripts/sync-versions.js keeps it in sync with package.json.
pub const PI_AI_VERSION: &str = "1.8.0";

#[cfg(test)]
mod tests {
    #[test]
    fn version_matches_upstream() {
        assert_eq!(super::PI_AI_VERSION, "1.8.0");
    }
}
