//! Port of packages/mcp/test/config-schema.test.ts at upstream 0b251093e.

mod config_schema {
    use pi_mcp::config::{McpServerConfigOptions, validate_mcp_server_config};
    use pi_mcp::config_schema::{MCP_HTTP_SERVER_SCHEMA, MCP_STDIO_SERVER_SCHEMA};
    use pi_schema::{CompileOptions, Validator, compile};
    use serde_json::{Value, json};

    fn check_stdio() -> Validator {
        compile(
            MCP_STDIO_SERVER_SCHEMA.as_value(),
            &CompileOptions::default(),
        )
        .unwrap()
    }

    fn check_http() -> Validator {
        compile(
            MCP_HTTP_SERVER_SCHEMA.as_value(),
            &CompileOptions::default(),
        )
        .unwrap()
    }

    fn kind(entry: &Value) -> &'static str {
        validate_mcp_server_config("server", entry, &McpServerConfigOptions::default()).kind()
    }

    #[test]
    fn agrees_with_the_validator_on_the_shared_fields() {
        let check_stdio = check_stdio();
        let check_http = check_http();
        // Entries the validator accepts must validate against the entry schemas.
        let stdio_entries = [
            json!({ "command": "npx", "args": ["-y", "server"], "env": { "KEY": "value" }, "cwd": "./tools" }),
            json!({ "type": "stdio", "command": "server", "description": "Local tools", "enabled": false, "timeout": 30 }),
        ];
        for entry in &stdio_entries {
            assert_eq!(kind(entry), "stdio", "{entry}");
            assert!(check_stdio.check(entry).unwrap(), "{entry}");
        }
        let http_entries = [
            json!({ "url": "https://example.com/mcp", "headers": { "Authorization": "Bearer x" } }),
            json!({ "type": "streamable-http", "url": "https://example.com/mcp" }),
            json!({
                "url": "https://example.com/mcp",
                "oauth": {
                    "clientId": "client",
                    "clientSecret": "secret",
                    "callbackUrl": "http://127.0.0.1:8080/cb",
                    "callbackPort": 8080,
                    "scope": "read write",
                    "clientName": "app",
                    "clientRegistration": "dcr",
                    "authServerMetadataUrl": "https://example.okta.com/.well-known/openid-configuration",
                },
            }),
        ];
        for entry in &http_entries {
            assert_eq!(kind(entry), "http", "{entry}");
            assert!(check_http.check(entry).unwrap(), "{entry}");
        }

        // Field values both the validator and the schemas reject.
        let invalid_stdio = [
            json!({ "command": "server", "timeout": 0 }),
            json!({ "command": "server", "args": "-y server" }),
            json!({ "command": "server", "env": { "KEY": 42 } }),
        ];
        for entry in &invalid_stdio {
            assert_eq!(kind(entry), "invalid", "{entry}");
            assert!(!check_stdio.check(entry).unwrap(), "{entry}");
        }
        let invalid_http = [
            json!({ "url": "ftp://example.com/mcp" }),
            json!({ "url": "https://" }),
            json!({ "url": "https://example.com/mcp", "oauth": { "callbackPort": 0 } }),
            json!({ "url": "https://example.com/mcp", "oauth": { "callbackUrl": "http://example.com/cb" } }),
            json!({ "url": "https://example.com/mcp", "oauth": { "callbackUrl": "http://localhost/cb?x=1" } }),
            json!({ "url": "https://example.com/mcp", "oauth": { "clientName": "  " } }),
            json!({ "url": "https://example.com/mcp", "oauth": { "clientRegistration": "manual" } }),
            json!({ "url": "https://example.com/mcp", "oauth": { "authServerMetadataUrl": "http://example.com/metadata" } }),
        ];
        for entry in &invalid_http {
            assert_eq!(kind(entry), "invalid", "{entry}");
            assert!(!check_http.check(entry).unwrap(), "{entry}");
        }
    }

    #[test]
    fn rejects_unknown_fields_that_the_validator_keeps_for_the_application() {
        let entry = json!({ "command": "server", "exposure": "direct" });
        assert_eq!(kind(&entry), "stdio");
        assert!(!check_stdio().check(&entry).unwrap());
    }
}
