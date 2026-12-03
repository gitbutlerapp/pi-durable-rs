//! Port of packages/ai/test/identity.test.ts at upstream 0b251093e.
//!
//! - The detailed `User-Agent` names the Rust process: `rust` where upstream writes `node/<version>` or
//!   `bun/<version>` (utils/identity.rs, deviations). `runtime` below is that part.
//! - "keeps the version constant in sync with package.json" reads upstream's package.json at the pin from the
//!   oracle's upstream build (`scripts/oracle-build.sh`), the package `PI_AI_VERSION` follows.
//! - The cases under "client identity in requests" send requests through api/openai-completions.ts, which comes in
//!   phase 7: they are ported and ignored, and `stream_completions` and `stream_simple_completions` below stand in
//!   for its `stream` and `streamSimple`.

#![allow(
    clippy::field_reassign_with_default,
    reason = "options set fields of the base options they deref to, which struct update syntax cannot reach"
)]

use std::sync::Arc;

use futures::FutureExt;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::{
    ApiKeyAuth, AssistantMessageEventStream, AuthResult, ClientAttribution, ClientIdentity,
    ClientIdentityTarget, Context, CreateModelsOptions, CreateProviderOptions, FetchFunction,
    Message, Model, ModelAuth, ModelCost, ModelInputModality, ModelsSimpleStreamOptions,
    MutableModels, PI_AI_VERSION, PI_ATTRIBUTION, ProviderApi, ProviderAuth, ProviderHeaders,
    ProviderStreamOptions, ProviderStreams, SimpleStreamOptions, TranscriptContext, UserAgentMode,
    UserMessage, UserMessageContent, create_models, create_provider, format_user_agent,
    get_attribution_headers, get_identity_headers, merge_client_identity, normalize_context,
    with_client_identity_mutable,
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

fn completions_model(provider: &str, base_url: &str, headers: Option<&[(&str, &str)]>) -> Model {
    Model {
        id: "test-model".to_owned(),
        name: "Test Model".to_owned(),
        api: "openai-completions".to_owned(),
        provider: provider.to_owned(),
        base_url: base_url.to_owned(),
        reasoning: false,
        input: vec![ModelInputModality::Text],
        cost: ModelCost::default(),
        context_window: 128000.0,
        max_tokens: 4096.0,
        headers: headers.map(self::headers),
        ..Model::default()
    }
}

/// A fetch that records the headers of the last request and answers with a two-chunk completions stream.
struct CapturingFetch {
    fetch: FetchFunction,
    captured: Arc<Mutex<Option<http::HeaderMap>>>,
}

impl CapturingFetch {
    fn headers(&self) -> http::HeaderMap {
        self.captured.lock().clone().expect("no request was sent")
    }
}

fn capturing_fetch() -> CapturingFetch {
    let captured: Arc<Mutex<Option<http::HeaderMap>>> = Arc::default();
    let record = captured.clone();
    let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
        *record.lock() = Some(request.headers().clone());
        async move {
            let chunks = [
                serde_json::json!({ "id": "chatcmpl-identity", "choices": [{ "delta": { "content": "ok" }, "finish_reason": null, "index": 0 }] }),
                serde_json::json!({
                    "id": "chatcmpl-identity",
                    "choices": [{ "delta": {}, "finish_reason": "stop", "index": 0 }],
                    "usage": { "prompt_tokens": 1, "completion_tokens": 1 },
                }),
            ];
            let body = format!(
                "{}\n\ndata: [DONE]\n\n",
                chunks
                    .iter()
                    .map(|chunk| format!("data: {}", pi_js::stringify(chunk)))
                    .collect::<Vec<_>>()
                    .join("\n\n")
            );
            let response = http::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(body)
                .unwrap();
            Ok(reqwest::Response::from(response))
        }
        .boxed()
    });
    CapturingFetch { fetch, captured }
}

/// The caller's context; upstream passes its normalized form, which `Models` normalizes again unchanged.
fn raw_context() -> Context {
    Context {
        messages: vec![Message::User(UserMessage {
            content: UserMessageContent::Text("hello".to_owned()),
            timestamp: 1.0,
            ..UserMessage::default()
        })],
        ..Context::default()
    }
}

fn context() -> TranscriptContext {
    normalize_context(&raw_context())
}

/// `stream` of api/openai-completions.ts, which comes in phase 7.
fn stream_completions(
    model: &Model,
    _context: &TranscriptContext,
    _options: Option<ProviderStreamOptions>,
) -> AssistantMessageEventStream {
    panic!("the {} API comes in phase 7", model.api)
}

/// `streamSimple` of api/openai-completions.ts, which comes in phase 7.
fn stream_simple_completions(
    model: &Model,
    _context: &TranscriptContext,
    _options: Option<SimpleStreamOptions>,
) -> AssistantMessageEventStream {
    panic!("the {} API comes in phase 7", model.api)
}

fn completions_api() -> ProviderApi {
    ProviderApi::Single(ProviderStreams {
        stream: Arc::new(stream_completions),
        stream_simple: Arc::new(stream_simple_completions),
        fetch_deferred: None,
        cancel_deferred: None,
    })
}

fn key_auth() -> ProviderAuth {
    ProviderAuth {
        api_key: Some(ApiKeyAuth {
            name: "Test".to_owned(),
            login: None,
            check: None,
            resolve: Arc::new(|_| {
                async {
                    Ok(Some(AuthResult {
                        auth: ModelAuth {
                            api_key: Some("key".to_owned()),
                            ..ModelAuth::default()
                        },
                        ..AuthResult::default()
                    }))
                }
                .boxed()
            }),
        }),
        oauth: None,
    }
}

mod client_identity {
    use super::*;

    #[test]
    fn keeps_the_version_constant_in_sync_with_package_json() {
        let path = pi_oracle::Oracle::shared()
            .cache()
            .join("packages/ai/package.json");
        let text = std::fs::read_to_string(&path).unwrap_or_else(|error| {
            panic!(
                "read {}: {error}; build upstream with scripts/oracle-build.sh",
                path.display()
            )
        });
        let pkg: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(Some(PI_AI_VERSION), pkg["version"].as_str());
    }

    #[test]
    fn formats_user_agents() {
        assert_eq!(
            format_user_agent(None),
            format!("pi/{PI_AI_VERSION} ({}; {RUNTIME}; {})", platform(), arch())
        );
        assert_eq!(
            format_user_agent(Some(&ClientIdentity {
                version: Some("9.9.9".to_owned()),
                ..ClientIdentity::default()
            })),
            format!("pi/9.9.9 ({}; {RUNTIME}; {})", platform(), arch())
        );
        assert_eq!(
            format_user_agent(Some(&ClientIdentity {
                user_agent: Some(UserAgentMode::Short),
                version: Some("9.9.9".to_owned()),
                ..ClientIdentity::default()
            })),
            "pi"
        );
        assert_eq!(
            format_user_agent(Some(&ClientIdentity {
                user_agent: Some(UserAgentMode::Custom("acme/1.0".to_owned())),
                ..ClientIdentity::default()
            })),
            "acme/1.0"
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
            headers(&[("User-Agent", &format_user_agent(None))])
        );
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

mod client_identity_in_requests {
    use super::*;

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn applies_the_identity_below_model_and_request_headers() {
        let capture = capturing_fetch();
        let model = completions_model(
            "openrouter",
            "https://openrouter.ai/api/v1",
            Some(&[("X-OpenRouter-Title", "model-title")]),
        );
        let mut options = ProviderStreamOptions::default();
        options.api_key = Some("key".to_owned());
        options.fetch = Some(capture.fetch.clone());
        options.identity = Some(ClientIdentity {
            attribution: Some(Some(PI_ATTRIBUTION.clone())),
            user_agent: Some(UserAgentMode::Short),
            ..ClientIdentity::default()
        });
        options.headers = Some(ProviderHeaders::from([("HTTP-Referer".to_owned(), None)]));
        stream_completions(&model, &context(), Some(options))
            .result()
            .await;

        let headers = capture.headers();
        assert_eq!(headers.get("user-agent").unwrap(), "pi");
        assert_eq!(headers.get("x-openrouter-title").unwrap(), "model-title");
        assert!(!headers.contains_key("http-referer"));
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn keeps_impersonating_model_headers_over_the_identity_user_agent() {
        let capture = capturing_fetch();
        let model = completions_model(
            "github-copilot",
            "https://api.githubcopilot.com",
            Some(&[("User-Agent", "GitHubCopilotChat/0.35.0")]),
        );
        let mut options = ProviderStreamOptions::default();
        options.api_key = Some("key".to_owned());
        options.fetch = Some(capture.fetch.clone());
        options.identity = Some(ClientIdentity {
            user_agent: Some(UserAgentMode::Custom("acme".to_owned())),
            ..ClientIdentity::default()
        });
        stream_completions(&model, &context(), Some(options))
            .result()
            .await;

        assert_eq!(
            capture.headers().get("user-agent").unwrap(),
            "GitHubCopilotChat/0.35.0"
        );
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn merges_request_identity_over_the_models_and_wrapper_identities() {
        let model = completions_model("openrouter", "https://openrouter.ai/api/v1", None);
        let attribution = |name: &str| ClientAttribution {
            name: name.to_owned(),
            url: "https://acme.example".to_owned(),
            categories: None,
        };
        let models = create_models(Some(CreateModelsOptions {
            identity: Some(ClientIdentity {
                attribution: Some(Some(attribution("models"))),
                user_agent: Some(UserAgentMode::Short),
                ..ClientIdentity::default()
            }),
            ..CreateModelsOptions::default()
        }));
        let provider = || {
            create_provider(CreateProviderOptions {
                id: "openrouter".to_owned(),
                auth: key_auth(),
                models: vec![pi_ai::AnyModel::Chat(model.clone())],
                api: Some(completions_api()),
                ..CreateProviderOptions::default()
            })
            .unwrap()
        };
        models.set_provider(provider());
        let send = |target: Arc<dyn MutableModels>, identity: Option<ClientIdentity>| {
            let model = model.clone();
            async move {
                let capture = capturing_fetch();
                let mut options = ModelsSimpleStreamOptions::default();
                options.fetch = Some(capture.fetch.clone());
                options.identity = identity;
                target
                    .stream_simple(&model, &raw_context(), Some(options))
                    .result()
                    .await;
                capture.headers()
            }
        };

        let from_models = send(models.clone(), None).await;
        assert_eq!(from_models.get("user-agent").unwrap(), "pi");
        assert_eq!(from_models.get("x-openrouter-title").unwrap(), "models");

        let wrapped = with_client_identity_mutable(
            models.clone(),
            ClientIdentity {
                attribution: Some(Some(attribution("wrapper"))),
                ..ClientIdentity::default()
            },
        );
        let from_wrapper = send(wrapped.clone(), None).await;
        assert_eq!(from_wrapper.get("user-agent").unwrap(), "pi");
        assert_eq!(from_wrapper.get("x-openrouter-title").unwrap(), "wrapper");
        assert_eq!(
            wrapped.get_model("openrouter", "test-model"),
            Some(model.clone())
        );
        // A MutableModels stays mutable.
        wrapped.delete_provider("openrouter");
        assert!(models.get_provider("openrouter").is_none());
        models.set_provider(provider());

        let from_request = send(
            wrapped,
            Some(ClientIdentity {
                attribution: Some(None),
                ..ClientIdentity::default()
            }),
        )
        .await;
        assert!(!from_request.contains_key("x-openrouter-title"));
        assert_eq!(from_request.get("user-agent").unwrap(), "pi");
    }

    #[tokio::test]
    #[ignore = "phase 7: openai-completions; port with a provider task: api/openai-completions.ts, 1,687 lines, with openai-completions-reasoning.ts, 206; the app streams only anthropic and openai-codex"]
    async fn sends_the_opencode_session_header_to_custom_providers_pointing_at_opencode() {
        let model = completions_model("custom-opencode", "https://opencode.ai/zen/v1", None);
        let models = create_models(None);
        models.set_provider(
            create_provider(CreateProviderOptions {
                id: "custom-opencode".to_owned(),
                auth: key_auth(),
                models: vec![pi_ai::AnyModel::Chat(model.clone())],
                api: Some(completions_api()),
                ..CreateProviderOptions::default()
            })
            .unwrap(),
        );
        let send = |headers: Option<ProviderHeaders>| {
            let models = models.clone();
            let model = model.clone();
            async move {
                let capture = capturing_fetch();
                let mut options = ModelsSimpleStreamOptions::default();
                options.fetch = Some(capture.fetch.clone());
                options.session_id = Some("session-1".to_owned());
                options.headers = headers;
                models
                    .stream_simple(&model, &raw_context(), Some(options))
                    .result()
                    .await;
                capture.headers()
            }
        };

        assert_eq!(
            send(None).await.get("x-opencode-session").unwrap(),
            "session-1"
        );
        assert_eq!(
            send(Some(ProviderHeaders::from([(
                "X-OpenCode-Session".to_owned(),
                Some("configured".to_owned())
            )])))
            .await
            .get("x-opencode-session")
            .unwrap(),
            "configured"
        );
    }
}
