//! Port of packages/ai/test/overflow.test.ts at upstream 0b251093e.

use pi_ai::types::{AssistantMessage, StopReason, Usage, UsageCost};
use pi_ai::utils::overflow::{is_context_overflow, is_recoverable_length};

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time after the epoch")
        .as_millis() as f64
}

fn create_error_message(error_message: &str, provider: &str) -> AssistantMessage {
    AssistantMessage {
        content: Vec::new(),
        api: "openai-completions".to_owned(),
        provider: provider.to_owned(),
        model: "qwen3.5:35b".to_owned(),
        usage: Usage::default(),
        stop_reason: StopReason::Error,
        error_message: Some(error_message.to_owned()),
        timestamp: now(),
        ..AssistantMessage::default()
    }
}

/// `createErrorMessage(errorMessage)` with the default provider `"ollama"`.
fn error_message(error_message: &str) -> AssistantMessage {
    create_error_message(error_message, "ollama")
}

mod iscontextoverflow {
    use super::*;

    // The 413 pattern is provider-agnostic, so a single Copilot-prefixed string and a single
    // non-Copilot string cover both branches of the regex; the bare forms cover the raw SDK output.
    // it.each "detects provider-independent request-size overflow: %s"
    fn detects_provider_independent_request_size_overflow(error: &str) {
        // The request can exceed the byte limit even with zero usage and a large token window.
        assert!(is_context_overflow(
            &error_message(error),
            Some(1_000_000.0)
        ));
        assert!(is_context_overflow(&error_message(error), None));
    }

    #[test]
    fn detects_provider_independent_request_size_overflow_copilot_prefix() {
        // formatProviderError prefix
        detects_provider_independent_request_size_overflow(
            r#"github-copilot API error (413): {"message":"failed to parse request","code":""}"#,
        );
    }

    #[test]
    fn detects_provider_independent_request_size_overflow_any_provider_prefix() {
        // any provider, not just Copilot
        detects_provider_independent_request_size_overflow(
            "custom-provider API error (413): Payload Too Large",
        );
    }

    #[test]
    fn detects_provider_independent_request_size_overflow_raw_sdk_error() {
        // raw SDK error
        detects_provider_independent_request_size_overflow(
            r#"413 {"error":{"message":"failed to parse request","code":""}}"#,
        );
    }

    #[test]
    fn detects_provider_independent_request_size_overflow_status_with_colon() {
        // status alone indicates overflow
        detects_provider_independent_request_size_overflow(
            r#"413: {"code":"plugin_request_too_large","message":"request too large"}"#,
        );
    }

    #[test]
    fn detects_provider_independent_request_size_overflow_bare_status() {
        // bare status at end of string
        detects_provider_independent_request_size_overflow("413");
    }

    // OpenCode Go reports its request body cap as HTTP 400. The "Upstream request failed" prefix also
    // matches a transient retry pattern, so overflow must win to compact instead of resending (#12625).
    #[test]
    fn detects_opencode_go_request_body_size_overflow_sent_as_http_400() {
        let error = r#"400: {"param":null,"type":"invalid_request_error","code":"invalid_request_error","message":"Upstream request failed: [invalid_request_error] decoded body exceeds 50331648 bytes (request_id: gw-ede9672ddf8c-33635dd)"}"#;
        assert!(is_context_overflow(
            &create_error_message(error, "opencode-go"),
            Some(1_000_000.0)
        ));
    }

    // Regression for #12343: request_too_large must be a complete error code, not part of another identifier.
    // it.each "detects a complete request-size error code: %s"
    fn detects_a_complete_request_size_error_code(error: &str) {
        assert!(is_context_overflow(&error_message(error), None));
    }

    #[test]
    fn detects_a_complete_request_size_error_code_bare() {
        detects_a_complete_request_size_error_code("request_too_large");
    }

    #[test]
    fn detects_a_complete_request_size_error_code_in_json_body() {
        detects_a_complete_request_size_error_code(
            r#"400 {"error":{"type":"request_too_large","message":"Request exceeds the maximum size"}}"#,
        );
    }

    #[test]
    fn detects_a_complete_request_size_error_code_upper_case() {
        detects_a_complete_request_size_error_code("Anthropic error: REQUEST_TOO_LARGE");
    }

    // it.each "does not match request-size error codes inside longer identifiers: %s"
    fn does_not_match_request_size_error_codes_inside_longer_identifiers(error: &str) {
        // Regression for #12343.
        assert!(!is_context_overflow(&error_message(error), Some(200000.0)));
    }

    #[test]
    fn does_not_match_request_size_error_codes_inside_longer_identifiers_prefixed_code() {
        does_not_match_request_size_error_codes_inside_longer_identifiers(
            r#"400 {"code":"plugin_request_too_large","message":"plugin input rejected"}"#,
        );
    }

    #[test]
    fn does_not_match_request_size_error_codes_inside_longer_identifiers_flag_name() {
        does_not_match_request_size_error_codes_inside_longer_identifiers(
            "400 invalid_request_error: my_plugin_request_too_large_flag was set",
        );
    }

    #[test]
    fn does_not_match_request_size_error_codes_inside_longer_identifiers_letter_before() {
        does_not_match_request_size_error_codes_inside_longer_identifiers(
            "Unknown error code xrequest_too_large",
        );
    }

    #[test]
    fn does_not_match_request_size_error_codes_inside_longer_identifiers_digit_after() {
        does_not_match_request_size_error_codes_inside_longer_identifiers(
            "Unknown error code request_too_large2",
        );
    }

    #[test]
    fn does_not_match_request_size_error_codes_inside_longer_identifiers_underscore_after() {
        does_not_match_request_size_error_codes_inside_longer_identifiers(
            "Unknown error code request_too_large_flag",
        );
    }

    // it.each "does not mistake unrelated errors for request-size overflow: %s"
    fn does_not_mistake_unrelated_errors_for_request_size_overflow(error: &str) {
        assert!(!is_context_overflow(&error_message(error), None));
    }

    #[test]
    fn does_not_mistake_unrelated_errors_for_request_size_overflow_other_status() {
        // other status, same body
        does_not_mistake_unrelated_errors_for_request_size_overflow(
            r#"github-copilot API error (400): {"message":"failed to parse request","code":""}"#,
        );
    }

    #[test]
    fn does_not_mistake_unrelated_errors_for_request_size_overflow_429() {
        does_not_mistake_unrelated_errors_for_request_size_overflow(
            "custom-provider API error (429): Too many requests",
        );
    }

    #[test]
    fn does_not_mistake_unrelated_errors_for_request_size_overflow_413_in_body() {
        // 413 in the body only
        does_not_mistake_unrelated_errors_for_request_size_overflow(
            r#"github-copilot API error (400): {"message":"failed to parse request: invalid value 413"}"#,
        );
    }

    #[test]
    fn does_not_mistake_unrelated_errors_for_request_size_overflow_413_not_at_start() {
        // 413 not at start
        does_not_mistake_unrelated_errors_for_request_size_overflow(
            "custom-provider API error (400): upstream mentioned OpenAI API error (413): invalid input",
        );
    }

    #[test]
    fn does_not_mistake_unrelated_errors_for_request_size_overflow_4130_status() {
        // 413 is a prefix, not the status
        does_not_mistake_unrelated_errors_for_request_size_overflow(
            "custom-provider API error (4130): invalid input",
        );
    }

    #[test]
    fn does_not_mistake_unrelated_errors_for_request_size_overflow_bare_4130() {
        // bare 4130 is not 413
        does_not_mistake_unrelated_errors_for_request_size_overflow("4130 failed to parse request");
    }

    #[test]
    fn limits_http_status_matching_to_failed_responses() {
        let message =
            error_message(r#"OpenAI API error (413): {"message":"failed to parse request"}"#);
        assert!(!is_context_overflow(
            &AssistantMessage {
                stop_reason: StopReason::Aborted,
                ..message.clone()
            },
            None
        ));
        assert!(!is_context_overflow(
            &AssistantMessage {
                stop_reason: StopReason::Stop,
                ..message
            },
            None
        ));
    }

    #[test]
    fn detects_explicit_ollama_prompt_too_long_errors() {
        let message =
            error_message("400 `prompt too long; exceeded max context length by 100918 tokens`");
        assert!(is_context_overflow(&message, Some(32768.0)));
    }

    #[test]
    fn detects_z_ai_prompt_too_long_errors() {
        // Regression for #9805.
        let message =
            create_error_message(r#"400 {"code":"1261","message":"Prompt too long"}"#, "zai");
        assert!(is_context_overflow(&message, Some(1048576.0)));
    }

    #[test]
    fn detects_z_ai_cn_endpoint_prompt_exceeds_max_length_errors() {
        // Regression for #10208.
        let message = create_error_message(
            r#"400 {"code":"1261","message":"Prompt exceeds max length"}"#,
            "zai",
        );
        assert!(is_context_overflow(&message, Some(1048576.0)));
    }

    #[test]
    fn detects_together_ai_context_length_errors() {
        let message = error_message(
            "400 The input (516368 tokens) is longer than the model's context length (262144 tokens).",
        );
        assert!(is_context_overflow(&message, Some(262144.0)));
    }

    #[test]
    fn detects_litellm_wrapped_openai_maximum_context_length_errors() {
        let message = error_message(
            "Error: 503 litellm.ServiceUnavailableError: litellm.MidStreamFallbackError: litellm.APIConnectionError: APIConnectionError: OpenAIException - Requested token count exceeds the model's maximum context length of 131072 tokens.",
        );
        assert!(is_context_overflow(&message, Some(131072.0)));
    }

    #[test]
    fn detects_litellm_pre_call_contextwindowexceedederror() {
        // Regression for #11492.
        let message = error_message(
            "400: {\"message\":\"litellm.ContextWindowExceededError: litellm.BadRequestError: litellm._pre_call_checks: Context Window exceeded for given call. No models have context window large enough for this call.\nModel=Qwen3.8-Flash-Next, Max Input Tokens=262144, Got=265262\nmodel=Qwen3.8-Flash-Next. context_window_fallbacks=None. fallbacks=[].\"}",
        );
        assert!(is_context_overflow(&message, Some(262144.0)));
    }

    #[test]
    fn detects_openai_compatible_parenthesized_maximum_context_length_errors() {
        let message = error_message(
            "Error: 400 Input length (265330) exceeds model's maximum context length (262144).",
        );
        assert!(is_context_overflow(&message, Some(262144.0)));
    }

    #[test]
    fn detects_openrouter_poolside_maximum_allowed_input_length_errors() {
        let message = error_message(
            "Provider returned error: Input length 131393 exceeds the maximum allowed input length of 131040 tokens.",
        );
        assert!(is_context_overflow(&message, Some(131072.0)));
    }

    #[test]
    fn detects_ds4_configured_context_size_errors() {
        let message = error_message(
            "400 Prompt has 256468 tokens, but the configured context size is 256000 tokens",
        );
        assert!(is_context_overflow(&message, Some(256000.0)));

        let comma_message = error_message(
            "Prompt has 5,958,968 tokens, but the configured context size is 256,000 tokens",
        );
        assert!(is_context_overflow(&comma_message, Some(256000.0)));
    }

    #[test]
    fn does_not_treat_generic_non_overflow_ollama_errors_as_overflow() {
        let message = error_message("500 `model runner crashed unexpectedly`");
        assert!(!is_context_overflow(&message, Some(32768.0)));
    }

    #[test]
    fn only_treats_bodyless_400_errors_as_overflow_for_cerebras() {
        // Regression for #9482. HTTP 413 is a request-size error for every provider,
        // but a bodyless HTTP 400 is only known to indicate overflow for Cerebras.
        let error = "400 status code (no body)";
        assert!(is_context_overflow(
            &create_error_message(error, "cerebras"),
            Some(131072.0)
        ));
        assert!(!is_context_overflow(
            &create_error_message(error, "opencode-go"),
            Some(1000000.0)
        ));
    }

    #[test]
    fn does_not_treat_bedrock_throttling_too_many_tokens_as_overflow() {
        // Bedrock returns this for HTTP 429 rate limiting, NOT context overflow.
        // formatBedrockError uses a human-readable prefix for ThrottlingException.
        let message =
            error_message("Throttling error: Too many tokens, please wait before trying again.");
        assert!(!is_context_overflow(&message, Some(200000.0)));
    }

    #[test]
    fn does_not_treat_bedrock_service_unavailable_as_overflow() {
        let message = error_message("Service unavailable: The service is temporarily unavailable.");
        assert!(!is_context_overflow(&message, Some(200000.0)));
    }

    #[test]
    fn does_not_treat_generic_rate_limit_errors_as_overflow() {
        let message = error_message("Rate limit exceeded, please retry after 30 seconds.");
        assert!(!is_context_overflow(&message, Some(200000.0)));
    }

    #[test]
    fn does_not_treat_http_429_style_errors_as_overflow() {
        let message = error_message("Too many requests. Please slow down.");
        assert!(!is_context_overflow(&message, Some(200000.0)));
    }

    #[derive(Default)]
    struct LengthStopOptions {
        input: f64,
        cache_read: f64,
        output: f64,
        cache_write: Option<f64>,
        api: Option<&'static str>,
        provider: Option<&'static str>,
        model: Option<&'static str>,
    }

    fn create_length_stop_message(options: LengthStopOptions) -> AssistantMessage {
        let cache_write = options.cache_write.unwrap_or(0.0);
        AssistantMessage {
            content: Vec::new(),
            api: options.api.unwrap_or("openai-completions").to_owned(),
            provider: options.provider.unwrap_or("test-provider").to_owned(),
            model: options.model.unwrap_or("test-model").to_owned(),
            usage: Usage {
                input: options.input,
                output: options.output,
                cache_read: options.cache_read,
                cache_write,
                total_tokens: options.input + options.cache_read + cache_write + options.output,
                cost: UsageCost::default(),
                ..Usage::default()
            },
            stop_reason: StopReason::Length,
            timestamp: now(),
            ..AssistantMessage::default()
        }
    }

    #[test]
    fn detects_xiaomi_style_overflow_length_stop_with_zero_output_and_filled_context() {
        let message = create_length_stop_message(LengthStopOptions {
            input: 58.0,
            cache_read: 1048512.0,
            output: 0.0,
            provider: Some("xiaomi"),
            model: Some("mimo-v2.6-pro"),
            ..LengthStopOptions::default()
        });
        assert!(is_context_overflow(&message, Some(1048576.0)));
    }

    #[test]
    fn treats_a_length_stop_below_the_desired_output_limit_as_recoverable() {
        let message = create_length_stop_message(LengthStopOptions {
            input: 3.0,
            cache_read: 253584.0,
            cache_write: Some(25554.0),
            output: 16.0,
            api: Some("openai-responses"),
            provider: Some("openai"),
            model: Some("gpt-5.6-sol"),
        });
        assert!(is_recoverable_length(&message, 128000.0));
    }

    #[test]
    fn does_not_recover_a_length_stop_that_reached_the_desired_output_limit() {
        let message = create_length_stop_message(LengthStopOptions {
            input: 4062.0,
            cache_read: 0.0,
            output: 1024.0,
            ..LengthStopOptions::default()
        });
        assert!(!is_recoverable_length(&message, 1024.0));
    }

    #[test]
    fn treats_zero_output_length_stops_as_recoverable_without_context_metadata() {
        let message = create_length_stop_message(LengthStopOptions {
            input: 100.0,
            cache_read: 0.0,
            output: 0.0,
            ..LengthStopOptions::default()
        });
        assert!(is_recoverable_length(&message, 128000.0));
    }

    #[test]
    fn does_not_treat_normal_length_stops_with_output_as_context_overflow() {
        let message = create_length_stop_message(LengthStopOptions {
            input: 1000.0,
            cache_read: 0.0,
            output: 4096.0,
            ..LengthStopOptions::default()
        });
        assert!(!is_context_overflow(&message, Some(200000.0)));
    }

    #[test]
    fn does_not_treat_zero_output_length_stops_far_below_context_as_context_overflow() {
        let message = create_length_stop_message(LengthStopOptions {
            input: 100.0,
            cache_read: 0.0,
            output: 0.0,
            ..LengthStopOptions::default()
        });
        assert!(!is_context_overflow(&message, Some(200000.0)));
    }
}
