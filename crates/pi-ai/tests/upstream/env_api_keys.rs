//! Port of packages/ai/test/env-api-keys.test.ts at upstream 0b251093e.
//!
//! The cases change the process environment, which every thread of the test process shares. Each case holds
//! `ENV_LOCK` and an `EnvRestore` guard, which puts the variables back as upstream's `afterEach` does.

use std::sync::{Mutex, MutexGuard};

use pi_ai::env_api_keys::{find_env_keys, get_env_api_key};

static ENV_LOCK: Mutex<()> = Mutex::new(());

const VARIABLES: [&str; 7] = [
    "COPILOT_GITHUB_TOKEN",
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "ZAI_CODING_CN_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_OAUTH_TOKEN",
    "ANTHROPIC_API_KEY",
];

/// The original values, restored on drop (`afterEach`).
struct EnvRestore {
    original: Vec<(&'static str, Option<String>)>,
    _lock: MutexGuard<'static, ()>,
}

fn env_restore() -> EnvRestore {
    let lock = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let original = VARIABLES
        .iter()
        .map(|name| (*name, std::env::var(name).ok()))
        .collect();
    EnvRestore {
        original,
        _lock: lock,
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (name, value) in &self.original {
            match value {
                None => remove(name),
                Some(value) => set(name, value),
            }
        }
    }
}

fn set(name: &str, value: &str) {
    // SAFETY: the cases that change the environment hold ENV_LOCK, and no other test reads these variables.
    unsafe { std::env::set_var(name, value) }
}

fn remove(name: &str) {
    // SAFETY: as in `set`.
    unsafe { std::env::remove_var(name) }
}

fn strings(values: &[&str]) -> Option<Vec<String>> {
    Some(values.iter().map(|value| (*value).to_owned()).collect())
}

mod environment_api_keys {
    use super::*;

    #[test]
    fn does_not_treat_generic_github_tokens_as_github_copilot_credentials() {
        let _env = env_restore();
        remove("COPILOT_GITHUB_TOKEN");
        set("GH_TOKEN", "gh-token");
        set("GITHUB_TOKEN", "github-token");

        assert_eq!(find_env_keys("github-copilot", None), None);
        assert_eq!(get_env_api_key("github-copilot", None), None);
    }

    #[test]
    fn resolves_github_copilot_credentials_from_copilot_github_token() {
        let _env = env_restore();
        set("COPILOT_GITHUB_TOKEN", "copilot-token");
        set("GH_TOKEN", "gh-token");
        set("GITHUB_TOKEN", "github-token");

        assert_eq!(
            find_env_keys("github-copilot", None),
            strings(&["COPILOT_GITHUB_TOKEN"])
        );
        assert_eq!(
            get_env_api_key("github-copilot", None).as_deref(),
            Some("copilot-token")
        );
    }

    #[test]
    fn resolves_zai_china_coding_plan_credentials_from_zai_coding_cn_api_key() {
        let _env = env_restore();
        set("ZAI_CODING_CN_API_KEY", "zai-coding-cn-token");

        assert_eq!(
            find_env_keys("zai-coding-cn", None),
            strings(&["ZAI_CODING_CN_API_KEY"])
        );
        assert_eq!(
            get_env_api_key("zai-coding-cn", None).as_deref(),
            Some("zai-coding-cn-token")
        );
    }

    #[test]
    fn reports_anthropic_auth_token_but_preserves_oauth_token_api_key_lookup() {
        let _env = env_restore();
        set("ANTHROPIC_AUTH_TOKEN", "auth-token");
        set("ANTHROPIC_OAUTH_TOKEN", "oauth-token");
        set("ANTHROPIC_API_KEY", "api-key");

        assert_eq!(
            find_env_keys("anthropic", None),
            strings(&[
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_OAUTH_TOKEN",
                "ANTHROPIC_API_KEY"
            ])
        );
        assert_eq!(
            get_env_api_key("anthropic", None).as_deref(),
            Some("oauth-token")
        );
    }

    #[test]
    fn does_not_return_anthropic_auth_token_as_an_api_key() {
        let _env = env_restore();
        set("ANTHROPIC_AUTH_TOKEN", "auth-token");
        remove("ANTHROPIC_OAUTH_TOKEN");
        remove("ANTHROPIC_API_KEY");

        assert_eq!(
            find_env_keys("anthropic", None),
            strings(&["ANTHROPIC_AUTH_TOKEN"])
        );
        assert_eq!(get_env_api_key("anthropic", None), None);
    }

    #[test]
    fn preserves_anthropic_oauth_token_as_an_api_key() {
        let _env = env_restore();
        remove("ANTHROPIC_AUTH_TOKEN");
        set("ANTHROPIC_OAUTH_TOKEN", "oauth-token");
        remove("ANTHROPIC_API_KEY");

        assert_eq!(
            find_env_keys("anthropic", None),
            strings(&["ANTHROPIC_OAUTH_TOKEN"])
        );
        assert_eq!(
            get_env_api_key("anthropic", None).as_deref(),
            Some("oauth-token")
        );
    }

    #[test]
    fn falls_back_to_anthropic_api_key_for_api_key_lookup() {
        let _env = env_restore();
        remove("ANTHROPIC_AUTH_TOKEN");
        remove("ANTHROPIC_OAUTH_TOKEN");
        set("ANTHROPIC_API_KEY", "api-key");

        assert_eq!(
            get_env_api_key("anthropic", None).as_deref(),
            Some("api-key")
        );
    }
}
