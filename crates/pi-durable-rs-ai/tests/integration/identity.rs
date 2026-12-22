//! The detailed `User-Agent` names the runtime as `rust`. `RUNTIME` below is that part.

use indexmap::IndexMap;
use pi_durable_rs_ai::{
    ClientAttribution, ClientIdentity, ClientIdentityTarget, PI_AI_VERSION, PI_ATTRIBUTION,
    UserAgentMode, format_user_agent, get_attribution_headers, get_identity_headers,
    merge_client_identity,
};

fn acme() -> ClientAttribution {
    ClientAttribution {
        name: "acme".to_owned(),
        url: "https://acme.example".to_owned(),
        categories: None,
    }
}

/// `process.platform`, as Node names it.
fn platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    }
}

/// `process.arch`, as Node names it.
fn arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        "x86" => "ia32",
        other => other,
    }
}

const RUNTIME: &str = "rust";

fn target<'a>(provider: &'a str, base_url: &'a str) -> ClientIdentityTarget<'a> {
    ClientIdentityTarget { provider, base_url }
}

fn headers(entries: &[(&str, &str)]) -> IndexMap<String, String> {
    entries
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn attribution(attribution: ClientAttribution) -> ClientIdentity {
    ClientIdentity {
        attribution: Some(Some(attribution)),
        ..ClientIdentity::default()
    }
}

/// The detailed `User-Agent` that providers other than pi.dev get.
pub(crate) fn user_agent_without_client() -> String {
    format_user_agent(Some(&ClientIdentity {
        client: Some(String::new()),
        ..ClientIdentity::default()
    }))
}

mod client_identity {
    use super::*;

    #[test]
    fn formats_user_agents() {
        assert_eq!(
            format_user_agent(None),
            format!(
                "pi/{PI_AI_VERSION} ({}; {RUNTIME}; {}) pi-ai",
                platform(),
                arch()
            )
        );
        assert_eq!(
            format_user_agent(Some(&ClientIdentity {
                version: Some("9.9.9".to_owned()),
                ..ClientIdentity::default()
            })),
            format!("pi/9.9.9 ({}; {RUNTIME}; {}) pi-ai", platform(), arch())
        );
        assert_eq!(
            format_user_agent(Some(&ClientIdentity {
                user_agent: Some(UserAgentMode::Short),
                version: Some("9.9.9".to_owned()),
                ..ClientIdentity::default()
            })),
            "pi pi-ai"
        );
        assert_eq!(
            format_user_agent(Some(&ClientIdentity {
                user_agent: Some(UserAgentMode::Custom("acme/1.0".to_owned())),
                ..ClientIdentity::default()
            })),
            "acme/1.0"
        );
    }

    fn client_user_agent(user_agent: Option<UserAgentMode>, client: &str) -> String {
        format_user_agent(Some(&ClientIdentity {
            user_agent,
            version: Some("9.9.9".to_owned()),
            client: Some(client.to_owned()),
            ..ClientIdentity::default()
        }))
    }

    #[test]
    fn appends_the_client_token_to_the_detailed_user_agent() {
        assert_eq!(
            client_user_agent(None, "pi-coding-agent"),
            format!(
                "pi/9.9.9 ({}; {RUNTIME}; {}) pi-coding-agent",
                platform(),
                arch()
            )
        );
    }

    #[test]
    fn appends_the_client_token_to_the_short_user_agent() {
        assert_eq!(
            client_user_agent(Some(UserAgentMode::Short), "pi-durable"),
            "pi pi-durable"
        );
    }

    #[test]
    fn appends_no_token_to_the_detailed_user_agent_for_an_empty_client() {
        assert_eq!(
            client_user_agent(None, ""),
            format!("pi/9.9.9 ({}; {RUNTIME}; {})", platform(), arch())
        );
    }

    #[test]
    fn appends_no_token_to_the_short_user_agent_for_an_empty_client() {
        assert_eq!(client_user_agent(Some(UserAgentMode::Short), ""), "pi");
    }

    #[test]
    fn leaves_a_custom_user_agent_unchanged_by_the_client() {
        assert_eq!(
            client_user_agent(
                Some(UserAgentMode::Custom("acme/1.0".to_owned())),
                "pi-coding-agent"
            ),
            "acme/1.0"
        );
    }

    #[test]
    fn merges_the_client_with_later_sources_winning() {
        assert_eq!(
            merge_client_identity(&[
                Some(&ClientIdentity {
                    client: Some("pi-agent-core".to_owned()),
                    ..ClientIdentity::default()
                }),
                Some(&ClientIdentity {
                    client: Some("pi-coding-agent".to_owned()),
                    ..ClientIdentity::default()
                }),
            ]),
            Some(ClientIdentity {
                client: Some("pi-coding-agent".to_owned()),
                ..ClientIdentity::default()
            })
        );
    }

    #[test]
    fn merges_identities_field_by_field() {
        assert_eq!(merge_client_identity(&[None, None]), None);
        assert_eq!(
            merge_client_identity(&[
                Some(&ClientIdentity {
                    attribution: Some(Some(PI_ATTRIBUTION.clone())),
                    user_agent: Some(UserAgentMode::Short),
                    client: Some("pi-agent-core".to_owned()),
                    ..ClientIdentity::default()
                }),
                Some(&ClientIdentity {
                    attribution: None,
                    version: Some("1.0.0".to_owned()),
                    ..ClientIdentity::default()
                }),
            ]),
            Some(ClientIdentity {
                attribution: Some(Some(PI_ATTRIBUTION.clone())),
                user_agent: Some(UserAgentMode::Short),
                version: Some("1.0.0".to_owned()),
                client: Some("pi-agent-core".to_owned()),
            })
        );
        assert_eq!(
            merge_client_identity(&[
                Some(&attribution(PI_ATTRIBUTION.clone())),
                Some(&ClientIdentity {
                    attribution: Some(None),
                    ..ClientIdentity::default()
                }),
            ]),
            Some(ClientIdentity {
                attribution: Some(None),
                ..ClientIdentity::default()
            })
        );
    }

    #[test]
    fn sends_no_attribution_unless_enabled() {
        let open_router = target("openrouter", "https://openrouter.ai/api/v1");
        assert_eq!(
            get_attribution_headers(&open_router, None),
            IndexMap::<String, String>::new()
        );
        assert_eq!(
            get_attribution_headers(
                &open_router,
                Some(&ClientIdentity {
                    attribution: Some(None),
                    ..ClientIdentity::default()
                })
            ),
            IndexMap::<String, String>::new()
        );
        assert_eq!(
            get_identity_headers(&open_router, None),
            headers(&[("User-Agent", &user_agent_without_client())])
        );
    }

    #[track_caller]
    fn sends_short_user_agent(base_url: &str, client: Option<&str>, expected: &str) {
        let identity = ClientIdentity {
            user_agent: Some(UserAgentMode::Short),
            client: client.map(str::to_owned),
            ..ClientIdentity::default()
        };
        assert_eq!(
            get_identity_headers(&target("custom", base_url), Some(&identity)),
            headers(&[("User-Agent", expected)])
        );
    }

    #[test]
    fn adds_the_default_client_token_to_pi_dev_requests() {
        sends_short_user_agent("https://pi.dev/api", None, "pi pi-ai");
    }

    #[test]
    fn adds_the_identity_s_client_token_to_requests_to_a_pi_dev_subdomain() {
        sends_short_user_agent(
            "https://radius.pi.dev/v1",
            Some("pi-coding-agent"),
            "pi pi-coding-agent",
        );
    }

    #[test]
    fn adds_no_token_to_first_party_requests_for_an_empty_client() {
        sends_short_user_agent("https://radius.pi.dev/v1", Some(""), "pi");
    }

    #[test]
    fn adds_no_client_token_to_another_provider_s_requests() {
        sends_short_user_agent(
            "https://openrouter.ai/api/v1",
            Some("pi-coding-agent"),
            "pi",
        );
    }

    #[test]
    fn adds_no_client_token_to_a_host_that_only_ends_in_pi_dev() {
        sends_short_user_agent("https://notpi.dev/v1", Some("pi-coding-agent"), "pi");
    }

    #[test]
    fn adds_no_client_token_to_a_host_that_only_starts_with_pi_dev() {
        sends_short_user_agent(
            "https://pi.dev.example.com/v1",
            Some("pi-coding-agent"),
            "pi",
        );
    }

    #[test]
    fn adds_no_client_token_when_the_base_url_is_not_a_url() {
        sends_short_user_agent("not a url", Some("pi-coding-agent"), "pi");
    }

    #[test]
    fn attributes_openrouter_requests() {
        let open_router = target("openrouter", "https://openrouter.ai/api/v1");
        assert_eq!(
            get_attribution_headers(&open_router, Some(&attribution(PI_ATTRIBUTION.clone()))),
            headers(&[
                ("HTTP-Referer", "https://pi.dev"),
                ("X-OpenRouter-Title", "pi"),
                ("X-OpenRouter-Categories", "cli-agent"),
            ])
        );
        assert_eq!(
            get_attribution_headers(
                &open_router,
                Some(&attribution(ClientAttribution {
                    categories: Some(vec!["cli-agent".to_owned(), "cloud-agent".to_owned()]),
                    ..acme()
                }))
            ),
            headers(&[
                ("HTTP-Referer", "https://acme.example"),
                ("X-OpenRouter-Title", "acme"),
                ("X-OpenRouter-Categories", "cli-agent,cloud-agent"),
            ])
        );
        assert_eq!(
            get_attribution_headers(
                &open_router,
                Some(&attribution(ClientAttribution {
                    categories: Some(Vec::new()),
                    ..acme()
                }))
            ),
            headers(&[
                ("HTTP-Referer", "https://acme.example"),
                ("X-OpenRouter-Title", "acme"),
            ])
        );
        // Custom providers routed through OpenRouter, including legacy base URLs that are not valid URLs.
        let custom = get_attribution_headers(
            &target("custom", "not-a-url-openrouter.ai"),
            Some(&attribution(PI_ATTRIBUTION.clone())),
        );
        assert_eq!(
            custom.get("X-OpenRouter-Title").map(String::as_str),
            Some("pi")
        );
    }

    #[test]
    fn attributes_nvidia_nim_requests_with_a_capitalized_name_and_opencode_requests_with_the_name()
    {
        assert_eq!(
            get_attribution_headers(
                &target("nvidia", "https://example.test/v1"),
                Some(&attribution(PI_ATTRIBUTION.clone()))
            ),
            headers(&[("X-BILLING-INVOKE-ORIGIN", "Pi")])
        );
        assert_eq!(
            get_attribution_headers(
                &target("custom-nim", "https://integrate.api.nvidia.com/v1"),
                Some(&attribution(acme()))
            ),
            headers(&[("X-BILLING-INVOKE-ORIGIN", "Acme")])
        );
        assert_eq!(
            get_attribution_headers(
                &target("opencode", "https://opencode.ai/zen/v1"),
                Some(&attribution(PI_ATTRIBUTION.clone()))
            ),
            headers(&[("x-opencode-client", "pi")])
        );
        assert_eq!(
            get_attribution_headers(
                &target("custom", "https://opencode.ai/zen/v1"),
                Some(&attribution(acme()))
            ),
            headers(&[("x-opencode-client", "acme")])
        );
    }

    #[test]
    fn does_not_attribute_nvidia_models_routed_through_gateways_to_nvidia() {
        assert!(
            !get_attribution_headers(
                &target("openrouter", "https://openrouter.ai/api/v1"),
                Some(&attribution(PI_ATTRIBUTION.clone()))
            )
            .contains_key("X-BILLING-INVOKE-ORIGIN")
        );
        assert_eq!(
            get_attribution_headers(
                &target("vercel-ai-gateway", "https://ai-gateway.vercel.sh/v1"),
                Some(&attribution(PI_ATTRIBUTION.clone()))
            ),
            IndexMap::<String, String>::new()
        );
    }
}
