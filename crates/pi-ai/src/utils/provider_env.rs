//! Port of packages/ai/src/utils/provider-env.ts at upstream 0b251093e.
//!
//! Not ported: `getBunSandboxEnvValue`: a fallback for Bun compiled binaries whose `process.env` is empty; Rust's
//! `std::env` reads the process environment directly.

use crate::types::ProviderEnv;

/// Resolve a provider env value from scoped overrides, then the process environment. Empty values count as unset.
pub fn get_provider_env_value(name: &str, env: Option<&ProviderEnv>) -> Option<String> {
    env.and_then(|env| env.get(name))
        .filter(|value| !value.is_empty())
        .cloned()
        .or_else(|| std::env::var(name).ok().filter(|value| !value.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_values_win_and_empty_values_fall_through() {
        let mut env = ProviderEnv::new();
        env.insert("PI_AI_TEST_PROVIDER_ENV".to_owned(), "scoped".to_owned());
        assert_eq!(
            get_provider_env_value("PI_AI_TEST_PROVIDER_ENV", Some(&env)).as_deref(),
            Some("scoped")
        );
        env.insert("PI_AI_TEST_PROVIDER_ENV".to_owned(), String::new());
        assert_eq!(
            get_provider_env_value("PI_AI_TEST_PROVIDER_ENV", Some(&env)),
            None
        );
        assert_eq!(
            get_provider_env_value("PI_AI_TEST_PROVIDER_ENV", None),
            None
        );
    }
}
