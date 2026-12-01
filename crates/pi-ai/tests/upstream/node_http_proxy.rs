//! Port of packages/ai/test/node-http-proxy.test.ts at upstream 0b251093e.
//!
//! The cases change the process environment, which every thread of the test process shares. Each case holds
//! `ENV_LOCK` and an `EnvRestore` guard, which puts the variables back as upstream's `afterEach` does.

use std::sync::{Mutex, MutexGuard};

use pi_ai::types::ProviderEnv;
use pi_ai::utils::node_http_proxy::{
    UNSUPPORTED_PROXY_PROTOCOL_MESSAGE, resolve_http_proxy_url_for_target,
};

static ENV_LOCK: Mutex<()> = Mutex::new(());

const PROXY_ENV_KEYS: [&str; 12] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "all_proxy",
    "npm_config_http_proxy",
    "npm_config_https_proxy",
    "npm_config_proxy",
    "npm_config_no_proxy",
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
    let original = PROXY_ENV_KEYS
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
        reset_proxy_env();
        for (name, value) in &self.original {
            if let Some(value) = value {
                set(name, value);
            }
        }
    }
}

fn set(name: &str, value: &str) {
    // SAFETY: the cases that change the environment hold ENV_LOCK, and no other test reads these variables.
    unsafe { std::env::set_var(name, value) }
}

fn reset_proxy_env() {
    for key in PROXY_ENV_KEYS {
        // SAFETY: as in `set`.
        unsafe { std::env::remove_var(key) }
    }
}

/// `resolveHttpProxyUrlForTarget(target)?.toString()`.
fn resolved(target: &str) -> Option<String> {
    resolve_http_proxy_url_for_target(target, None)
        .unwrap()
        .map(|url| url.to_string())
}

mod node_http_proxy_resolution {
    use super::*;

    #[test]
    fn respects_no_proxy_exclusions() {
        let _env = env_restore();
        reset_proxy_env();
        set("HTTPS_PROXY", "http://proxy.example:8080");
        set("NO_PROXY", "bedrock-runtime.us-east-1.amazonaws.com");

        assert_eq!(
            resolved("https://bedrock-runtime.us-east-1.amazonaws.com"),
            None
        );
    }

    #[test]
    fn resolves_http_and_https_proxy_urls() {
        let _env = env_restore();
        reset_proxy_env();
        set("HTTPS_PROXY", "http://proxy.example:8080");

        assert_eq!(
            resolved("https://bedrock-runtime.us-east-1.amazonaws.com").as_deref(),
            Some("http://proxy.example:8080/")
        );
    }

    #[test]
    fn prefers_scoped_proxy_env_aliases_before_process_env_aliases() {
        let _env = env_restore();
        reset_proxy_env();
        set("https_proxy", "http://process-proxy.example:8080");

        let env = ProviderEnv::from([(
            "HTTPS_PROXY".to_owned(),
            "http://scoped-proxy.example:8080".to_owned(),
        )]);
        assert_eq!(
            resolve_http_proxy_url_for_target(
                "https://bedrock-runtime.us-east-1.amazonaws.com",
                Some(&env)
            )
            .unwrap()
            .map(|url| url.to_string())
            .as_deref(),
            Some("http://scoped-proxy.example:8080/")
        );
    }

    #[test]
    fn rejects_socks_and_pac_proxy_urls_explicitly() {
        let _env = env_restore();
        reset_proxy_env();
        set("HTTPS_PROXY", "socks5://proxy.example:1080");

        let error = resolve_http_proxy_url_for_target(
            "https://bedrock-runtime.us-east-1.amazonaws.com",
            None,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains(UNSUPPORTED_PROXY_PROTOCOL_MESSAGE),
            "{error}"
        );
    }

    #[test]
    fn handles_subdomain_wildcards_ipv6_and_ports_in_no_proxy() {
        let _env = env_restore();
        reset_proxy_env();
        set("HTTPS_PROXY", "http://proxy.example:8080");
        set(
            "NO_PROXY",
            "example.com, .wildcard.org, *.star.net, ::1, [2001:db8::1], 127.0.0.1:8080",
        );

        assert_eq!(resolved("https://example.com"), None);
        assert_eq!(resolved("https://api.example.com"), None);
        assert_eq!(resolved("https://wildcard.org"), None);
        assert_eq!(resolved("https://api.wildcard.org"), None);
        assert_eq!(resolved("https://star.net"), None);
        assert_eq!(resolved("https://api.star.net"), None);
        assert_eq!(
            resolved("https://notexample.com").as_deref(),
            Some("http://proxy.example:8080/")
        );

        assert_eq!(resolved("https://[::1]:80"), None);
        assert_eq!(resolved("https://[2001:db8::1]"), None);
        assert_eq!(resolved("https://127.0.0.1:8080"), None);
        assert_eq!(
            resolved("https://127.0.0.1:3000").as_deref(),
            Some("http://proxy.example:8080/")
        );
    }
}
