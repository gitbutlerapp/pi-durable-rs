use std::sync::LazyLock;

use pi_durable_rs_chord::context::Context;
use pi_durable_rs_js::AbortReason;
use regex::Regex;

use crate::env::ExecutionEnv;

static UNICODE_SPACES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("[\u{00A0}\u{2000}-\u{200A}\u{202F}\u{205F}\u{3000}]").unwrap());
const NARROW_NO_BREAK_SPACE: &str = "\u{202F}";

static AM_PM: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i) (AM|PM)\.").unwrap());

pub async fn resolve_tool_path(
    env: &dyn ExecutionEnv,
    path: &str,
    context: &Context,
) -> Result<String, AbortReason> {
    env.absolute_path(&UNICODE_SPACES.replace_all(path, " "), context)
        .await
        .map_err(AbortReason::error)
}

fn nfd(text: &str) -> String {
    icu_normalizer::DecomposingNormalizerBorrowed::new_nfd()
        .normalize(text)
        .into_owned()
}

pub async fn resolve_read_tool_path(
    env: &dyn ExecutionEnv,
    path: &str,
    context: &Context,
) -> Result<String, AbortReason> {
    let resolved = resolve_tool_path(env, path, context).await?;
    let variants = [
        resolved.clone(),
        AM_PM
            .replace_all(&resolved, format!("{NARROW_NO_BREAK_SPACE}$1."))
            .into_owned(),
        nfd(&resolved),
        resolved.replace('\'', "\u{2019}"),
        nfd(&resolved).replace('\'', "\u{2019}"),
    ];

    let mut seen: Vec<&String> = Vec::new();
    for variant in &variants {
        if seen.contains(&variant) {
            continue;
        }
        seen.push(variant);
        if env
            .exists(variant, context)
            .await
            .map_err(AbortReason::error)?
        {
            return Ok(variant.clone());
        }
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;

    use super::*;
    use crate::tools::env::testing::LocalEnv;

    #[tokio::test]
    async fn resolves_relative_paths_against_the_cwd_with_unicode_spaces_as_spaces() {
        let dir = tempfile::tempdir().unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved = resolve_tool_path(&*env, "sub/a\u{00A0}b\u{202F}c", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(resolved, dir.path().join("sub/a b c").to_string_lossy());
    }

    #[tokio::test]
    async fn keeps_a_leading_at_of_a_path() {
        let dir = tempfile::tempdir().unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved = resolve_tool_path(&*env, "@types/global.d.ts", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            resolved,
            dir.path().join("@types/global.d.ts").to_string_lossy()
        );
    }

    #[tokio::test]
    async fn read_path_finds_the_macos_screenshot_variant() {
        let dir = tempfile::tempdir().unwrap();
        let name = "Screenshot 2024 at 10.00.00\u{202F}PM.png";
        std::fs::write(dir.path().join(name), "x").unwrap();
        let env = LocalEnv::new("local", dir.path());
        let resolved = resolve_read_tool_path(
            &*env,
            "Screenshot 2024 at 10.00.00 PM.png",
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        assert_eq!(resolved, dir.path().join(name).to_string_lossy());

        let missing = resolve_read_tool_path(&*env, "missing's.txt", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(missing, dir.path().join("missing's.txt").to_string_lossy());

        let curly = "it\u{2019}s.txt";
        std::fs::write(dir.path().join(curly), "x").unwrap();
        let resolved = resolve_read_tool_path(&*env, "it's.txt", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(resolved, dir.path().join(curly).to_string_lossy());
    }
}
