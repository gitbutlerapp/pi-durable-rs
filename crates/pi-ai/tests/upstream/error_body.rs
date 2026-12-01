//! Port of packages/ai/test/error-body.test.ts at upstream 0b251093e.
//!
//! Unit tests for the shared provider error-body normalizer. These cover one synthesized error object per SDK shape
//! (Mistral, openai APIError, @google/genai ApiError, AWS Bedrock ServiceException), plus the non-Error fallback,
//! truncation, the empty parsed-body edge case, and the formatProviderError compose helper.
//!
//! Upstream builds the SDK error objects with `Object.assign(new Error(...), fields)`; here they are `SdkError`s with
//! the same fields. A class instance or response stream in a field is `SdkErrorValue::Instance` or `::Stream`.

use std::sync::Arc;

use pi_ai::utils::diagnostics::DiagnosticErrorCode;
use pi_ai::utils::error_body::{
    MAX_PROVIDER_ERROR_BODY_CHARS, SdkError, SdkErrorMetadata, SdkErrorResponse, SdkErrorValue,
    format_provider_error, normalize_provider_error, truncate_error_text, with_cause_detail,
};
use serde_json::{Value, json};

fn sdk_error(message: &str) -> SdkError {
    SdkError::new(message)
}

fn text(value: &str) -> Option<SdkErrorValue> {
    Some(SdkErrorValue::Json(Value::String(value.to_owned())))
}

fn parsed(value: Value) -> Option<SdkErrorValue> {
    Some(SdkErrorValue::Json(value))
}

mod normalizeprovidererror {
    use super::*;

    #[test]
    fn extracts_status_and_body_from_a_mistral_shaped_error() {
        let error = SdkError {
            status_code: Some(403.0),
            body: text(r#"{"error":"blocked by gateway WAF"}"#),
            ..sdk_error("Mistral request failed")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.status, Some(403.0));
        assert_eq!(
            norm.body.as_deref(),
            Some(r#"{"error":"blocked by gateway WAF"}"#)
        );
        assert!(!norm.message_carries_body);
    }

    #[test]
    fn reads_the_parsed_body_off_an_openai_apierror_when_the_message_is_opaque() {
        // makeMessage(status, error, message) yields "<status> status code (no body)"
        // when the parsed body is unparsed, while the body stays on error.error.
        let error = SdkError {
            status: Some(403.0),
            error: parsed(json!({ "error": "blocked by gateway WAF" })),
            ..sdk_error("403 status code (no body)")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.status, Some(403.0));
        assert_eq!(
            norm.body.as_deref(),
            Some(r#"{"error":"blocked by gateway WAF"}"#)
        );
        assert!(!norm.message_carries_body);
    }

    #[test]
    fn preserves_the_message_when_google_genai_already_folds_the_body_into_it() {
        let body = json!({ "error": { "code": 403, "message": "Permission denied" } });
        let error = SdkError {
            status: Some(403.0),
            ..sdk_error(&pi_js::stringify(&body))
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.status, Some(403.0));
        assert!(norm.message_carries_body);
        assert_eq!(norm.message, pi_js::stringify(&body));
    }

    #[test]
    fn extracts_status_and_body_from_a_bedrock_shaped_serviceexception() {
        let error = SdkError {
            name: "UnknownError".to_owned(),
            metadata: Some(SdkErrorMetadata {
                http_status_code: Some(403.0),
            }),
            response: Some(SdkErrorResponse {
                status_code: Some(403.0),
                body: text(r#"{"message":"blocked by gateway WAF"}"#),
            }),
            ..sdk_error("UnknownError")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.status, Some(403.0));
        assert_eq!(
            norm.body.as_deref(),
            Some(r#"{"message":"blocked by gateway WAF"}"#)
        );
        assert!(!norm.message_carries_body);
    }

    #[test]
    fn ignores_a_bedrock_response_stream_instead_of_serializing_its_internals() {
        let error = SdkError {
            name: "ValidationException".to_owned(),
            metadata: Some(SdkErrorMetadata {
                http_status_code: Some(400.0),
            }),
            response: Some(SdkErrorResponse {
                status_code: Some(400.0),
                // `{ pipe: () => undefined, _events: { close: [null, null] } }`
                body: Some(SdkErrorValue::Stream),
            }),
            ..sdk_error(
                "Invocation of model ID anthropic.claude-opus-5 with on-demand throughput isn't supported.",
            )
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.status, Some(400.0));
        assert_eq!(norm.body, None);
        assert!(
            norm.message
                .contains("on-demand throughput isn't supported")
        );
        assert!(norm.message_carries_body);
    }

    #[test]
    fn ignores_a_class_instance_response_body_without_a_pipe_method_instead_of_serializing_it() {
        // Not every SDK response wrapper is a node stream: web ReadableStreams
        // and SDK-specific wrapper classes have no `pipe`, but serializing them
        // still yields internals-noise that would replace the real message.
        let error = SdkError {
            name: "ValidationException".to_owned(),
            metadata: Some(SdkErrorMetadata {
                http_status_code: Some(400.0),
            }),
            response: Some(SdkErrorResponse {
                status_code: Some(400.0),
                // `new SdkHttpResponseBody()`
                body: Some(SdkErrorValue::Instance),
            }),
            ..sdk_error("Input is too long for requested model.")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.status, Some(400.0));
        assert_eq!(norm.body, None);
        assert!(norm.message.contains("Input is too long"));
        assert!(norm.message_carries_body);
    }

    #[test]
    fn ignores_a_class_instance_error_field_instead_of_serializing_it() {
        let error = SdkError {
            status: Some(502.0),
            // `new SdkInnerError()`
            error: Some(SdkErrorValue::Instance),
            ..sdk_error("TLS handshake failed")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.body, None);
        assert_eq!(norm.message, "TLS handshake failed");
        assert!(norm.message_carries_body);
    }

    #[test]
    fn still_surfaces_a_plain_parsed_json_body_object() {
        let error = SdkError {
            status: Some(400.0),
            error: parsed(json!({ "message": "schema validation failed", "field": "tools[0]" })),
            ..sdk_error("400 status code (no body)")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(
            norm.body.as_deref(),
            Some(r#"{"message":"schema validation failed","field":"tools[0]"}"#)
        );
        assert!(!norm.message_carries_body);
    }

    #[test]
    fn json_stringifies_a_non_error_thrown_value() {
        let norm = normalize_provider_error(&json!({ "reason": "boom" }));

        assert_eq!(norm.status, None);
        assert_eq!(norm.body, None);
        assert_eq!(norm.message, r#"{"reason":"boom"}"#);
        assert!(!norm.message_carries_body);
    }

    #[test]
    fn treats_an_empty_parsed_body_object_as_no_body() {
        let error = SdkError {
            status: Some(403.0),
            error: parsed(json!({})),
            ..sdk_error("403 status code (no body)")
        };

        let norm = normalize_provider_error(&error);

        assert_eq!(norm.body, None);
        assert!(norm.message_carries_body);
    }

    #[test]
    fn truncates_the_body_at_the_cap() {
        let long_body = "x".repeat(MAX_PROVIDER_ERROR_BODY_CHARS + 50);
        let error = SdkError {
            status_code: Some(500.0),
            body: text(&long_body),
            ..sdk_error("failed")
        };

        let norm = normalize_provider_error(&error);

        let body = norm.body.expect("a body");
        assert!(body.contains("... [truncated 50 chars]"));
        assert!(body.len() < long_body.len());
    }

    #[test]
    fn sets_messagecarriesbody_when_the_message_already_contains_the_extracted_body() {
        let error = SdkError {
            status_code: Some(500.0),
            body: text("upstream exploded"),
            ..sdk_error("500: upstream exploded")
        };

        let norm = normalize_provider_error(&error);

        assert!(norm.message_carries_body);
    }
}

mod formatprovidererror {
    use super::*;

    fn opaque_openai_error() -> SdkError {
        SdkError {
            status: Some(403.0),
            error: parsed(json!({ "error": "blocked by gateway WAF" })),
            ..sdk_error("403 status code (no body)")
        }
    }

    #[test]
    fn surfaces_status_and_body_without_a_prefix() {
        let norm = normalize_provider_error(&opaque_openai_error());

        let formatted = format_provider_error(&norm, None);

        assert!(formatted.contains("403"));
        assert!(formatted.contains("blocked by gateway WAF"));
        assert_ne!(formatted, "403 status code (no body)");
    }

    #[test]
    fn applies_a_provider_prefix_with_status_and_body() {
        let norm = normalize_provider_error(&opaque_openai_error());

        assert_eq!(
            format_provider_error(&norm, Some("OpenAI API error")),
            r#"OpenAI API error (403): {"error":"blocked by gateway WAF"}"#
        );
    }

    #[test]
    fn preserves_the_message_with_prefix_status_when_it_already_carries_the_body() {
        let body = pi_js::stringify(&json!({ "error": { "message": "Permission denied" } }));
        let norm = normalize_provider_error(&SdkError {
            status: Some(403.0),
            ..sdk_error(&body)
        });

        assert_eq!(
            format_provider_error(&norm, Some("OpenAI API error")),
            format!("OpenAI API error (403): {body}")
        );
    }

    #[test]
    fn returns_the_bare_message_for_a_non_error_value() {
        let norm = normalize_provider_error(&json!({ "reason": "boom" }));

        assert_eq!(format_provider_error(&norm, None), r#"{"reason":"boom"}"#);
    }
}

// #9265
mod truncateerrortext {
    use super::*;

    // Upstream measures V8's heap: a slice of the 6 MB body would keep all of it alive with the excerpt. A Rust
    // excerpt is a new `String`, so the check is that it owns only the excerpt's bytes.
    #[test]
    fn keeps_an_excerpt_that_does_not_hold_the_whole_body_alive() {
        let kept = {
            let body = "<html>".repeat(1_000_000);
            truncate_error_text(&body, MAX_PROVIDER_ERROR_BODY_CHARS)
        };
        assert!(kept.starts_with("<html><html>"));
        assert!(kept.ends_with(&format!(
            "[truncated {} chars]",
            6_000_000 - MAX_PROVIDER_ERROR_BODY_CHARS
        )));
        assert!(kept.capacity() < 1_000_000);
    }
}

mod connection_error_cause_detail {
    use super::*;

    #[test]
    fn appends_the_deepest_cause_of_a_connection_error_with_no_status_or_body() {
        let socket_error = SdkError {
            code: Some(DiagnosticErrorCode::String("ECONNREFUSED".to_owned())),
            ..sdk_error("connect ECONNREFUSED 127.0.0.1:8080")
        };
        let fetch_error = SdkError {
            name: "TypeError".to_owned(),
            cause: Some(Arc::new(socket_error)),
            ..sdk_error("fetch failed")
        };
        let error = SdkError {
            cause: Some(Arc::new(fetch_error)),
            ..sdk_error("Connection error.")
        };

        assert_eq!(
            format_provider_error(&normalize_provider_error(&error), None),
            "Connection error.: connect ECONNREFUSED 127.0.0.1:8080"
        );
    }

    #[test]
    fn adds_the_error_code_when_the_cause_message_lacks_it() {
        let cause = SdkError {
            code: Some(DiagnosticErrorCode::String("UND_ERR_SOCKET".to_owned())),
            ..sdk_error("other side closed")
        };
        let error = SdkError {
            cause: Some(Arc::new(cause)),
            ..sdk_error("Connection error.")
        };

        assert_eq!(
            with_cause_detail(&error),
            "Connection error.: other side closed (UND_ERR_SOCKET)"
        );
    }

    #[test]
    fn leaves_errors_without_a_cause_unchanged() {
        assert_eq!(
            with_cause_detail(&sdk_error("Connection error.")),
            "Connection error."
        );
    }

    // Upstream calls the openai SDK, which wraps undici's failure as `"Connection error."` with the cause chain. Rust
    // has no SDK: a provider sends the request with reqwest and turns the failure into the SDK's error with
    // `SdkError::connection_error`, as this test does.
    #[tokio::test]
    async fn surfaces_the_reason_from_a_real_openai_sdk_connection_failure() {
        // The client reads the proxy variables other modules set (crate::env_lock).
        let _env = crate::env_lock::lock_env_async().await;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        let port = listener.local_addr().expect("an address").port();
        drop(listener);

        let failure = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
            .body(r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#)
            .send()
            .await
            .expect_err("nothing listens on the port");
        let error = SdkError::connection_error(&failure);

        assert_eq!(
            format_provider_error(&normalize_provider_error(&error), None),
            format!("Connection error.: connect ECONNREFUSED 127.0.0.1:{port}")
        );
    }
}
