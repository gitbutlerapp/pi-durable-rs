//! Port of packages/mcp/test/config.test.ts at upstream 0b251093e.

use pi_mcp::config::McpServerConfigResult;

/// The error of an invalid entry, or the empty string.
fn error_of(result: &McpServerConfigResult) -> String {
    match result {
        McpServerConfigResult::Invalid { error } => error.clone(),
        McpServerConfigResult::Stdio { .. } | McpServerConfigResult::Http { .. } => String::new(),
    }
}

mod validatemcpserverconfig {
    use std::sync::{Arc, Mutex};

    use pi_mcp::config::{
        McpServerConfigOptions, McpServerConfigResult, validate_mcp_server_config,
    };
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    use super::error_of;

    fn validate(name: &str, raw: &Value) -> McpServerConfigResult {
        validate_mcp_server_config(name, raw, &McpServerConfigOptions::default())
    }

    #[test]
    fn accepts_stdio_and_http_entries_and_keeps_them_as_given() {
        let stdio = json!({ "command": "npx", "args": ["-y", "server"], "env": { "A": "1" }, "cwd": "sub", "enabled": false });
        assert_eq!(
            serde_json::to_value(validate("files", &stdio)).unwrap(),
            json!({ "kind": "stdio", "config": stdio })
        );
        assert_eq!(
            validate("files", &json!({ "type": "stdio", "command": "x" })).kind(),
            "stdio"
        );

        let http = json!({
            "url": "https://example.com/mcp",
            "headers": { "Authorization": "Bearer token" },
            "oauth": { "clientId": "id", "callbackPort": 8080, "scope": "read" },
            "timeout": 30,
            "description": "Docs",
            "protocol": "2026-07-28",
        });
        let result = validate("docs", &http);
        assert_eq!(
            serde_json::to_value(&result).unwrap(),
            json!({ "kind": "http", "config": http })
        );
        // Upstream also checks that the config is the entry object itself (`toBe`); the Rust config is the typed
        // struct read from it, compared above.
        for kind in ["http", "streamable-http"] {
            assert_eq!(
                validate(
                    "docs",
                    &json!({ "type": kind, "url": "http://localhost:3000/mcp" })
                )
                .kind(),
                "http"
            );
        }
    }

    #[test]
    fn picks_the_transport_from_type_url_and_command() {
        // With both, url wins unless the type says stdio.
        assert_eq!(
            validate("s", &json!({ "url": "https://a.example", "command": "x" })).kind(),
            "http"
        );
        assert_eq!(
            validate(
                "s",
                &json!({ "type": "stdio", "url": "https://a.example", "command": "x" })
            )
            .kind(),
            "stdio"
        );
        assert_eq!(
            error_of(&validate("s", &json!({ "type": "http", "command": "x" }))),
            "server \"s\" needs either \"command\" (stdio) or \"url\" (streamable HTTP)"
        );
        assert_eq!(
            error_of(&validate(
                "s",
                &json!({ "type": "sse", "url": "https://a.example/sse" })
            )),
            "server \"s\": legacy SSE transport is not supported; use the streamable HTTP URL"
        );
    }

    #[test]
    fn reports_invalid_names_and_fields() {
        let cases: [(&str, Value, &str); 14] = [
            (
                "bad name",
                json!({ "command": "x" }),
                "invalid server name \"bad name\" (use letters, digits, \"_\" and \"-\")",
            ),
            ("s", json!("npx"), "server \"s\" must be an object"),
            ("s", json!([]), "server \"s\" must be an object"),
            (
                "s",
                json!({ "command": "x", "enabled": "yes" }),
                "server \"s\": enabled must be a boolean",
            ),
            (
                "s",
                json!({ "command": "x", "description": 1 }),
                "server \"s\": description must be a string",
            ),
            (
                "s",
                json!({ "command": "x", "timeout": 0 }),
                "server \"s\": timeout must be a positive number of seconds",
            ),
            (
                "s",
                json!({ "command": "x", "protocol": "legacy" }),
                "server \"s\": protocol must be \"auto\" or \"2026-07-28\"",
            ),
            (
                "s",
                json!({ "command": "x", "args": "a b" }),
                "server \"s\": args must be an array of strings",
            ),
            (
                "s",
                json!({ "command": "x", "env": { "A": 1 } }),
                "server \"s\": env must map names to strings",
            ),
            (
                "s",
                json!({ "command": "x", "cwd": 1 }),
                "server \"s\": cwd must be a string",
            ),
            (
                "s",
                json!({ "url": "file:///x" }),
                "server \"s\": url must be an http or https URL",
            ),
            (
                "s",
                json!({ "url": "not a url" }),
                "server \"s\": url must be an http or https URL",
            ),
            (
                "s",
                json!({ "url": "https://a.example", "headers": { "A": 1 } }),
                "server \"s\": headers must map names to strings",
            ),
            (
                "s",
                json!({}),
                "server \"s\" needs either \"command\" (stdio) or \"url\" (streamable HTTP)",
            ),
        ];
        for (name, raw, error) in &cases {
            assert_eq!(error_of(&validate(name, raw)), *error);
        }
    }

    fn oauth(settings: Value) -> String {
        error_of(&validate(
            "s",
            &json!({ "url": "https://a.example", "oauth": settings }),
        ))
    }

    #[test]
    fn checks_oauth_settings() {
        assert_eq!(oauth(json!("x")), "server \"s\": oauth must be an object");
        assert_eq!(
            oauth(json!({ "clientId": 1 })),
            "server \"s\": oauth.clientId must be a string"
        );
        assert_eq!(
            oauth(json!({ "clientSecret": 1 })),
            "server \"s\": oauth.clientSecret must be a string"
        );
        assert_eq!(
            oauth(json!({ "callbackPort": 70000 })),
            "server \"s\": oauth.callbackPort must be a port number"
        );
        assert!(
            oauth(json!({ "callbackUrl": "https://localhost/callback" }))
                .contains("oauth.callbackUrl must be an http URI")
        );
        assert!(
            oauth(json!({ "callbackUrl": "http://example.com/callback" }))
                .contains("oauth.callbackUrl must be an http URI")
        );
        assert!(
            oauth(json!({ "callbackUrl": "http://localhost/callback?x=1" }))
                .contains("oauth.callbackUrl must be an http URI")
        );
        assert_eq!(
            oauth(json!({ "callbackUrl": "http://[::1]:8080/cb", "callbackPort": 8080 })),
            ""
        );
        assert_eq!(
            oauth(json!({ "callbackUrl": "http://localhost:8080/cb", "callbackPort": 9090 })),
            "server \"s\": oauth.callbackUrl and oauth.callbackPort name different ports"
        );
        assert_eq!(
            oauth(json!({ "scope": 1 })),
            "server \"s\": oauth.scope must be a string"
        );
        assert_eq!(
            oauth(json!({ "clientName": " " })),
            "server \"s\": oauth.clientName must be a non-empty string"
        );
        assert_eq!(
            oauth(json!({ "clientRegistration": "x" })),
            "server \"s\": oauth.clientRegistration must be \"auto\", \"dcr\", or \"cimd\""
        );
        assert_eq!(
            oauth(json!({ "clientRegistration": "dcr", "clientName": "app" })),
            ""
        );
        assert!(
            oauth(json!({ "authServerMetadataUrl": "http://auth.example/.well-known/x" }))
                .contains("oauth.authServerMetadataUrl must be an https URL")
        );
        assert_eq!(
            oauth(json!({ "authServerMetadataUrl": "http://127.0.0.1/.well-known/x" })),
            ""
        );
    }

    fn entry(oauth: Value) -> Value {
        json!({ "url": "https://a.example", "oauth": oauth })
    }

    #[test]
    fn allows_cimd_only_with_the_application_s_check_of_the_callback() {
        assert_eq!(
            error_of(&validate(
                "s",
                &entry(json!({ "clientRegistration": "cimd" }))
            )),
            "server \"s\": oauth.clientRegistration \"cimd\" is not supported: there are no Client ID Metadata Documents"
        );
        let checked: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let recorder = Arc::clone(&checked);
        let options = McpServerConfigOptions {
            check_metadata_document_callback: Some(Arc::new(move |callback_url: Option<&str>| {
                recorder
                    .lock()
                    .unwrap()
                    .push(callback_url.map(str::to_string));
                callback_url
                    .is_some_and(|url| url.ends_with("/other"))
                    .then(|| "the documents do not list it".to_string())
            })),
        };
        assert_eq!(
            validate_mcp_server_config(
                "s",
                &entry(json!({ "clientRegistration": "cimd" })),
                &options
            )
            .kind(),
            "http"
        );
        assert_eq!(
            error_of(&validate_mcp_server_config(
                "s",
                &entry(
                    json!({ "clientRegistration": "cimd", "callbackUrl": "http://localhost/other" })
                ),
                &options,
            )),
            "server \"s\": the documents do not list it"
        );
        assert_eq!(
            *checked.lock().unwrap(),
            Vec::from([None, Some("http://localhost/other".to_string())])
        );
        assert_eq!(
            error_of(&validate_mcp_server_config(
                "s",
                &entry(json!({ "clientRegistration": "cimd", "clientId": "id" })),
                &options
            )),
            "server \"s\": oauth.clientRegistration \"cimd\" cannot be combined with oauth.clientId or oauth.clientName"
        );
    }
}

mod extending_validatemcpserverconfig {
    use pi_mcp::config::{
        McpServerConfigOptions, McpServerConfigResult, validate_mcp_server_config,
    };
    use serde_json::{Value, json};

    /// An application's own fields, like p2's `shared` and `runOn`, checked on the result.
    fn validate_app_config(name: &str, raw: &Value) -> String {
        let result = validate_mcp_server_config(name, raw, &McpServerConfigOptions::default());
        let extra = match &result {
            McpServerConfigResult::Invalid { error } => return error.clone(),
            McpServerConfigResult::Stdio { config } => &config.extra,
            McpServerConfigResult::Http { config } => &config.extra,
        };
        let shared = extra.get("shared");
        let run_on = extra.get("runOn");
        if shared.is_some_and(|shared| !shared.is_boolean()) {
            return format!("server \"{name}\": shared must be a boolean");
        }
        if matches!(result, McpServerConfigResult::Http { .. }) && run_on.is_some() {
            return format!("server \"{name}\": runOn is for stdio");
        }
        let shared = shared.map_or_else(|| "undefined".to_string(), Value::to_string);
        format!("{} shared={shared}", result.kind())
    }

    #[test]
    fn keeps_unknown_fields_for_the_caller_after_the_shared_fields_are_valid() {
        assert_eq!(
            validate_app_config(
                "s",
                &json!({ "command": "x", "shared": true, "runOn": "host" })
            ),
            "stdio shared=true"
        );
        assert_eq!(
            validate_app_config("s", &json!({ "url": "https://a.example", "runOn": "host" })),
            "server \"s\": runOn is for stdio"
        );
        assert_eq!(
            validate_app_config("s", &json!({ "command": "x", "shared": 1 })),
            "server \"s\": shared must be a boolean"
        );
        // The shared fields are reported first.
        assert_eq!(
            validate_app_config(
                "s",
                &json!({ "command": "x", "shared": 1, "enabled": "no" })
            ),
            "server \"s\": enabled must be a boolean"
        );
    }
}

mod ismcpserveroverride {
    use pi_mcp::config::is_mcp_server_override;
    use serde_json::{Value, json};

    fn is_override(entry: Value) -> bool {
        is_mcp_server_override(entry.as_object().unwrap())
    }

    #[test]
    fn is_true_for_entries_without_command_url_or_type() {
        assert!(is_override(json!({ "enabled": false })));
        assert!(is_override(json!({})));
        assert!(!is_override(json!({ "command": "x" })));
        assert!(!is_override(json!({ "url": "https://a.example" })));
        assert!(!is_override(json!({ "type": "stdio", "enabled": false })));
    }
}
