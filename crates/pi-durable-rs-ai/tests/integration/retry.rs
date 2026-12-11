//! `it.each` cases are one test each, named after the case's title and its input. `vi.fn` mocks are counters and
//! call logs behind a mutex.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_durable_rs_ai::providers::faux::{FauxAssistantMessageOptions, faux_assistant_message};
use pi_durable_rs_ai::types::{
    AssistantContent, AssistantMessage, ProviderError, StopReason, TextContent,
};
use pi_durable_rs_ai::utils::retry::{
    RetryCallbacks, RetryPolicy, is_retryable_assistant_error, retry_assistant_call, retry_delay_ms,
};

const OPENAI_EXPLICIT_RETRY_MESSAGE: &str = "An error occurred while processing your request. You can retry your request, or contact us through our help center at help.openai.com if the error persists. Please include the request ID req_******** in your message.";
const BEDROCK_EXPLICIT_RETRY_MESSAGE: &str = r#"{"message":"The system encountered an unexpected error during processing. Try your request again."}"#;
const NVIDIA_NIM_RESOURCE_EXHAUSTED_MESSAGE: &str =
    "ResourceExhausted: Worker local total request limit reached (288/48)";
const BUN_FETCH_SOCKET_CLOSED_MESSAGE: &str = "The socket connection was closed unexpectedly. For more information, pass `verbose: true` in the second argument to fetch()";
const OPENAI_RESPONSES_EARLY_EOF_MESSAGE: &str =
    "OpenAI Responses stream ended before a terminal response event";
const WRAPPED_DNS_LOOKUP_ERROR: &str = "The pending stream has been canceled (caused by: getaddrinfo ENOTFOUND bedrock-runtime.us-east-1.amazonaws.com)";
const AZURE_PEAK_LOAD_ERROR: &str = "The system is currently experiencing high demand and cannot process your request. Your request exceeds the maximum usage size allowed during peak load. For improved capacity reliability, consider switching to Provisioned Throughput.";
const CODEX_CONNECTION_LIMIT_ERROR: &str = "Codex error: Responses websocket connection limit reached (60 minutes). Create a new websocket connection to continue.";

/// `fauxAssistantMessage("", { stopReason: "error", errorMessage })`.
fn error_message(error_message: &str) -> AssistantMessage {
    faux_assistant_message(
        "",
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::Error),
            error_message: Some(error_message.to_owned()),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

/// `fauxAssistantMessage(text)`.
fn text_message(text: &str) -> AssistantMessage {
    faux_assistant_message(text, FauxAssistantMessageOptions::default())
}

/// `fauxAssistantMessage("", { stopReason: "aborted" })`.
fn aborted_message() -> AssistantMessage {
    faux_assistant_message(
        "",
        FauxAssistantMessageOptions {
            stop_reason: Some(StopReason::Aborted),
            ..FauxAssistantMessageOptions::default()
        },
    )
}

fn retryable(message: &str) -> bool {
    is_retryable_assistant_error(&error_message(message))
}

fn text_content(text: &str) -> Vec<AssistantContent> {
    vec![AssistantContent::Text(TextContent::new(text))]
}

/// One test per `it.each` input: `each!(check; name => input, ...)` runs `check(input)`.
macro_rules! each {
    ($check:ident; $($name:ident => $input:expr),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                $check($input);
            }
        )+
    };
}

mod provider_retry_classification {
    use super::*;

    fn matches(error_message: &str) {
        assert!(retryable(error_message), "{error_message}");
    }

    fn does_not_match(error_message: &str) {
        assert!(!retryable(error_message), "{error_message}");
    }

    // Regression for #12124: the Codex WebSocket lifetime limit is recoverable on a fresh connection.
    each!(matches;
        matches_the_codex_websocket_connection_lifetime_limit_text => CODEX_CONNECTION_LIMIT_ERROR,
        matches_the_codex_websocket_connection_lifetime_limit_code => "Codex error: websocket_connection_limit_reached",
    );

    #[test]
    fn does_not_match_a_generic_connection_limit() {
        assert!(!retryable("connection limit reached"));
    }

    #[test]
    fn matches_explicit_provider_retry_guidance() {
        assert!(retryable(OPENAI_EXPLICIT_RETRY_MESSAGE));
        assert!(retryable(BEDROCK_EXPLICIT_RETRY_MESSAGE));
        assert!(retryable(NVIDIA_NIM_RESOURCE_EXHAUSTED_MESSAGE));
    }

    #[test]
    fn matches_bun_fetch_socket_drop_wording() {
        assert!(retryable(BUN_FETCH_SOCKET_CLOSED_MESSAGE));
    }

    #[test]
    fn matches_upstream_request_buffer_exhaustion_wording() {
        assert!(retryable(
            "Error: exceeded request buffer limit while retrying upstream"
        ));
    }

    each!(matches;
        matches_dns_transport_failure_wording_wrapped_dns_lookup_error => WRAPPED_DNS_LOOKUP_ERROR,
        matches_dns_transport_failure_wording_connect_enotfound => "connect ENOTFOUND api.example.com",
        matches_dns_transport_failure_wording_eai_again => "EAI_AGAIN api.example.com",
        matches_dns_transport_failure_wording_getaddrinfo_failed => "getaddrinfo failed for api.example.com",
    );

    each!(matches;
        // Regression for #12128: bare Node socket error codes.
        matches_node_socket_error_codes_read_econnreset => "read ECONNRESET",
        matches_node_socket_error_codes_connect_etimedout => "connect ETIMEDOUT 140.82.113.3:443",
        matches_node_socket_error_codes_write_epipe => "write EPIPE",
        matches_node_socket_error_codes_connect_econnrefused => "connect ECONNREFUSED 127.0.0.1:443",
        matches_node_socket_error_codes_econnaborted => "ECONNABORTED",
        matches_node_socket_error_codes_connection_reset_by_peer => "Connection reset by peer",
    );

    each!(does_not_match;
        does_not_match_socket_error_codes_inside_longer_identifiers_execonnreset => "Invalid value EXECONNRESET",
        does_not_match_socket_error_codes_inside_longer_identifiers_etimedoutx => "Unknown field ETIMEDOUTX",
        does_not_match_socket_error_codes_inside_longer_identifiers_err_epipe_id => "Invalid key ERR_EPIPE_ID",
    );

    // Regression for #10379.
    each!(matches;
        matches_http_2_pending_stream_cancellation_bare => "The pending stream has been canceled",
        matches_http_2_pending_stream_cancellation_with_cause => "The pending stream has been canceled (caused by: socket closed)",
    );

    each!(matches;
        // Regression for #10965 (provider unknown, no status code in the message).
        matches_service_unavailable_wording_temporarily_unavailable => "The service is temporarily unavailable. Please retry later.",
        // Bedrock ServiceUnavailableException as formatted by formatBedrockError.
        matches_service_unavailable_wording_bedrock => "Service unavailable: The service is temporarily unavailable.",
    );

    each!(matches;
        // Regression for #10996: node-fetch errors from the google-vertex OAuth token refresh.
        matches_node_fetch_request_failure_wording_empty_reason => "request to https://oauth2.googleapis.com/token failed, reason:",
        matches_node_fetch_request_failure_wording_econnrefused => "request to https://oauth2.googleapis.com/token failed, reason: connect ECONNREFUSED 127.0.0.1:9",
    );

    each!(matches;
        // Regression for #10920: gateway upstream failures sent as `response.failed` error codes.
        matches_gateway_upstream_failure_wording_unable_to_forward => "unknown: Unable to forward upstream stream",
        matches_gateway_upstream_failure_wording_upstream_request_failed => "upstream_error: Upstream request failed",
        matches_gateway_upstream_failure_wording_stream_interrupted => "upstream_stream_read_error: Upstream response stream was interrupted",
        matches_gateway_upstream_failure_wording_http2_stream_failed => "Upstream HTTP/2 stream failed",
        // Regression for #12605.
        matches_gateway_upstream_failure_wording_sse_stream_failed => "upstream_error: upstream SSE stream failed",
    );

    #[test]
    fn matches_gateway_wording_for_a_stream_cut_short_mid_reply() {
        // Regression for #11879.
        let error_message =
            "Claude Code's stream from Anthropic was cut short after the reply had begun";
        assert!(retryable(error_message));
    }

    each!(matches;
        // Regression for #12227: gateway mid-stream `event: error` frames without a status code.
        matches_gateway_provider_failure_wording_provider_temporarily_unavailable => "The provider is temporarily unavailable. Retry shortly.",
        matches_gateway_provider_failure_wording_upstream_provider_temporarily_unavailable => "The upstream provider is temporarily unavailable. Try again shortly.",
        matches_gateway_provider_failure_wording_ended_the_response => "The provider ended the response before it was complete.",
        matches_gateway_provider_failure_wording_connection_reset => "The connection to the provider was reset. Retry shortly.",
        matches_gateway_provider_failure_wording_reported_a_failure => "The provider reported a failure while generating the response.",
    );

    each!(does_not_match;
        does_not_match_lasting_provider_unavailable_wording_for_this_model => "Provider unavailable for this model",
        does_not_match_lasting_provider_unavailable_wording_in_your_region => "The provider is unavailable in your region",
    );

    #[test]
    fn matches_gateway_wording_for_a_closed_connection() {
        // Regression for #12064.
        let error_message =
            r#"{"type":"error","error":{"type":"api_error","message":"Connection closed."}}"#;
        assert!(retryable(error_message));
    }

    // Regression for #12240 and #2952.
    each!(matches;
        matches_request_rate_throttle_wording_your_request_rate => "Your request rate increased too quickly",
        matches_request_rate_throttle_wording_request_rate => "Request rate increased too quickly. To ensure system stability, please adjust your client logic to scale requests more smoothly over time.",
    );

    #[test]
    fn matches_openai_responses_streams_that_end_before_terminal_events() {
        assert!(retryable(OPENAI_RESPONSES_EARLY_EOF_MESSAGE));
    }

    #[test]
    fn matches_azure_peak_load_capacity_errors() {
        // Regression for #9669.
        assert!(retryable(AZURE_PEAK_LOAD_ERROR));
    }

    #[test]
    fn keeps_provider_limit_errors_non_retryable() {
        assert!(!retryable("429 quota exceeded"));
    }

    #[test]
    fn keeps_the_chatgpt_subscription_usage_limit_non_retryable() {
        let error_message = r#"OpenAI API error (429): {"code":"subscription_sharing_usage_limit_exceeded","message":"Usage limit reached."}"#;
        assert!(!retryable(error_message));
    }

    #[test]
    fn keeps_the_chatgpt_business_workspace_usage_limit_non_retryable() {
        let error_message = r#"OpenAI API error (429): {"code":"subscription_sharing_workplace_individual_usage_limit_exceeded","message":"Usage limit reached."}"#;
        assert!(!retryable(error_message));
    }

    each!(does_not_match;
        keeps_the_google_ai_ultra_monthly_allowance_non_retryable => "429 You've reached your monthly Google AI Ultra allowance in third-party apps. Switch to a Gemini API key (https://aistudio.google.com/apikey) or wait for it to reset. Learn more: https://ai.dev/connect",
        keeps_the_google_ai_ultra_allowance_hint_non_retryable => "429 Rate limit exceeded (usage per month). Monthly Google AI Ultra allowance reached. Use a Gemini API key until then. Learn more: https://ai.dev/connect",
        keeps_a_model_outside_the_google_ai_ultra_plan_non_retryable => "429 Resource exhausted. gemini-4-hydrogen is not available on the Google AI Ultra plan. Choose another model.",
        keeps_a_daily_limit_non_retryable => "429 You have reached today's request limit for this model.",
    );

    each!(matches;
        a_reached_allowance_does_not_span_a_line_feed => "429 You've reached your monthly Google\nAI Ultra allowance",
        a_reached_allowance_does_not_span_a_carriage_return => "429 You've reached your monthly Google\rAI Ultra allowance",
        a_reached_allowance_does_not_span_a_line_separator => "429 You've reached your monthly Google\u{2028}AI Ultra allowance",
        a_reached_allowance_does_not_span_a_paragraph_separator => "429 You've reached your monthly Google\u{2029}AI Ultra allowance",
    );

    each!(matches;
        retries_temporary_chatgpt_subscription_errors_usage_unavailable => "subscription_sharing_usage_unavailable: Usage cannot be checked.",
        retries_temporary_chatgpt_subscription_errors_user_unavailable => "subscription_sharing_user_unavailable: User cannot be loaded.",
    );

    #[test]
    fn classifies_assistant_error_messages() {
        assert!(retryable("overloaded_error"));
        // Regression for #9627.
        assert!(retryable("520 status code (no body)"));
        assert!(retryable("524 status code (no body)"));
        assert!(retryable(
            "525 <!DOCTYPE html><title>SSL handshake failed</title>"
        ));
        assert!(!is_retryable_assistant_error(&text_message("not an error")));
    }

    each!(does_not_match;
        // Regression for #11057: status codes inside ids or other numbers are not status codes.
        does_not_match_status_codes_inside_ids_or_longer_numbers_request_id => r#"401 {"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"},"request_id":"req_011CU503xyz"}"#,
        does_not_match_status_codes_inside_ids_or_longer_numbers_byte_count => "400 image exceeds 5 MB maximum: 5316784 bytes > 5242880 bytes",
    );

    each!(matches;
        retries_temporary_provider_failures_repeat_the_request_later => "Unable to process request. Repeat the request later.",
        retries_temporary_provider_failures_admission_ceiling => "waited 73.4s in queue, reaching this model's admission ceiling of 60s; retry after the hinted delay",
        retries_temporary_provider_failures_anthropic_api_error => r#"{"type":"error","error":{"details":null,"type":"api_error","message":"Unable to complete this request right now. Please try again."},"request_id":"req_011CgfE1bTgPTDsor4TsApFv"}"#,
        retries_temporary_provider_failures_finish_reason_error => "Provider finish_reason: error",
        // Regression for #12622: transient Gemini malformed-response stops on native Google adapters.
        retries_temporary_provider_failures_malformed_response => "Provider stopped with: MALFORMED_RESPONSE",
        retries_temporary_provider_failures_empty_response => "Provider returned an empty response",
        retries_temporary_provider_failures_stopped_before_completing => "Upstream error from Relace: The model stopped before completing the response.",
    );

    // Regression for #12573: the token throttle was not retried, while the request throttle was.
    each!(matches;
        retries_bedrock_throttling_too_many_tokens => "Throttling error: Too many tokens, please wait before trying again.",
        retries_bedrock_throttling_too_many_requests => "Throttling error: Too many requests, please wait before trying again.",
    );

    each!(does_not_match;
        // #12573: the Bedrock throttle prefix must start the message.
        does_not_retry_throttling_prefix_inside_the_message => "Validation error: unexpected Throttling error: prefix",
        // A cancellation, usually the user's.
        does_not_retry_the_operation_was_aborted => "The operation was aborted",
        // Only Anthropic's internal error is retried, not other error types.
        does_not_retry_invalid_request_error => r#"{"type":"error","error":{"type":"invalid_request_error","message":"messages: at least one message is required"}}"#,
        // A refusal ends the stream with a finish reason other than `error`.
        does_not_retry_finish_reason_content_filter => "Provider finish_reason: content_filter",
        // Non-transient native Google finish reasons (#12622).
        does_not_retry_malformed_function_call => "Provider stopped with: MALFORMED_FUNCTION_CALL",
        does_not_retry_safety => "Provider stopped with: SAFETY",
        // The quota exclusions are checked before the retryable patterns.
        does_not_retry_api_error_with_quota_exceeded => r#"{"type":"error","error":{"type":"api_error","message":"Monthly quota exceeded"}}"#,
    );
}

mod retrydelayms {
    use super::*;

    fn policy(base_delay_ms: f64, max_agent_delay_ms: Option<f64>) -> RetryPolicy {
        RetryPolicy {
            base_delay_ms,
            max_agent_delay_ms,
            ..RetryPolicy::default()
        }
    }

    #[test]
    fn caps_agent_retry_delay() {
        // Regression for #8826.
        assert_eq!(retry_delay_ms(&policy(2000.0, None), 6.0), 60000.0);
        assert_eq!(retry_delay_ms(&policy(2000.0, Some(5000.0)), 5.0), 5000.0);
        assert_eq!(retry_delay_ms(&policy(2000.0, Some(0.0)), 5.0), 0.0);
    }
}

mod retryassistantcall {
    use super::*;
    use pi_durable_rs_js::abort::AbortController;

    fn disabled() -> RetryPolicy {
        RetryPolicy {
            enabled: false,
            max_retries: 3.0,
            base_delay_ms: 0.0,
            max_agent_delay_ms: None,
        }
    }

    fn enabled() -> RetryPolicy {
        RetryPolicy {
            enabled: true,
            max_retries: 3.0,
            base_delay_ms: 0.0,
            max_agent_delay_ms: None,
        }
    }

    /// `vi.fn(async () => ...)`: a producer that records how often it was called.
    #[derive(Clone, Default)]
    struct Produce {
        calls: Arc<Mutex<usize>>,
    }

    impl Produce {
        /// The producer; `respond(n)` makes the response of call `n` (0-based).
        fn with(
            &self,
            respond: impl Fn(usize) -> AssistantMessage,
        ) -> impl FnMut() -> std::future::Ready<Result<AssistantMessage, ProviderError>> {
            let calls = self.calls.clone();
            move || {
                let mut calls = calls.lock();
                let n = *calls;
                *calls += 1;
                std::future::ready(Ok(respond(n)))
            }
        }

        fn times(&self) -> usize {
            *self.calls.lock()
        }
    }

    /// The arguments of each `onRetryScheduled` call.
    type Scheduled = Arc<Mutex<Vec<(f64, f64, f64, String)>>>;
    /// The arguments of each `onRetryFinished` call.
    type Finished = Arc<Mutex<Vec<(bool, f64, Option<String>)>>>;

    fn on_retry_scheduled(
        calls: &Scheduled,
    ) -> Option<pi_durable_rs_ai::utils::retry::OnRetryScheduled> {
        let calls = calls.clone();
        Some(Box::new(
            move |attempt, max_attempts, delay_ms, error_message| {
                calls
                    .lock()
                    .push((attempt, max_attempts, delay_ms, error_message));
                Box::pin(async { Ok(()) })
            },
        ))
    }

    fn on_retry_finished(
        calls: &Finished,
    ) -> Option<pi_durable_rs_ai::utils::retry::OnRetryFinished> {
        let calls = calls.clone();
        Some(Box::new(move |success, attempt, final_error| {
            calls.lock().push((success, attempt, final_error));
            Box::pin(async { Ok(()) })
        }))
    }

    #[tokio::test]
    async fn returns_a_successful_response_immediately_without_retrying() {
        let produce = Produce::default();
        let res = retry_assistant_call(
            produce.with(|_| text_message("ok")),
            Some(&enabled()),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(res.content, text_content("ok"));
        assert_eq!(produce.times(), 1);
    }

    #[tokio::test]
    async fn does_not_retry_an_aborted_message() {
        let produce = Produce::default();
        let scheduled = Scheduled::default();
        let callbacks = RetryCallbacks {
            on_retry_scheduled: on_retry_scheduled(&scheduled),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(|_| aborted_message()),
            Some(&enabled()),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.stop_reason, StopReason::Aborted);
        assert_eq!(produce.times(), 1);
        assert!(scheduled.lock().is_empty());
    }

    #[tokio::test]
    async fn does_not_retry_a_non_retryable_error_quota_billing() {
        let produce = Produce::default();
        let scheduled = Scheduled::default();
        let finished = Finished::default();
        let callbacks = RetryCallbacks {
            on_retry_scheduled: on_retry_scheduled(&scheduled),
            on_retry_finished: on_retry_finished(&finished),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(|_| error_message("insufficient_quota")),
            Some(&enabled()),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.stop_reason, StopReason::Error);
        assert_eq!(produce.times(), 1);
        assert!(scheduled.lock().is_empty());
        assert!(finished.lock().is_empty());
    }

    #[tokio::test]
    async fn retries_a_transient_error_up_to_maxretries_then_returns_the_final_error() {
        let produce = Produce::default();
        let scheduled = Scheduled::default();
        let finished = Finished::default();
        let callbacks = RetryCallbacks {
            on_retry_scheduled: on_retry_scheduled(&scheduled),
            on_retry_finished: on_retry_finished(&finished),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(|_| error_message("terminated")),
            Some(&enabled()),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.stop_reason, StopReason::Error);
        assert_eq!(produce.times(), 4); // 1 initial + 3 retries
        assert_eq!(scheduled.lock().len(), 3);
        assert!(
            finished
                .lock()
                .contains(&(false, 3.0, Some("terminated".to_owned())))
        );
    }

    #[tokio::test]
    async fn reports_capped_retry_delays() {
        // Regression for #8826.
        let policy = RetryPolicy {
            enabled: true,
            max_retries: 4.0,
            base_delay_ms: 10.0,
            max_agent_delay_ms: Some(15.0),
        };
        let produce = Produce::default();
        let scheduled = Scheduled::default();
        let callbacks = RetryCallbacks {
            on_retry_scheduled: on_retry_scheduled(&scheduled),
            ..RetryCallbacks::default()
        };

        retry_assistant_call(
            produce.with(|n| {
                if n + 1 < 5 {
                    error_message("terminated")
                } else {
                    text_message("recovered")
                }
            }),
            Some(&policy),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();

        let delays: Vec<f64> = scheduled.lock().iter().map(|call| call.2).collect();
        assert_eq!(delays, [10.0, 15.0, 15.0, 15.0]);
    }

    // Regression for #10506.
    #[tokio::test]
    async fn stops_retrying_once_a_call_succeeds_and_removes_backoff_abort_listeners() {
        let controller = AbortController::new();
        let produce = Produce::default();
        let finished = Finished::default();
        let callbacks = RetryCallbacks {
            on_retry_finished: on_retry_finished(&finished),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(|n| {
                if n + 1 < 4 {
                    error_message("terminated")
                } else {
                    text_message("recovered")
                }
            }),
            Some(&enabled()),
            Some(controller.signal()),
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.content, text_content("recovered"));
        assert_eq!(produce.times(), 4);
        assert!(finished.lock().contains(&(true, 3.0, None)));
        assert_eq!(controller.signal().listener_count(), 0);
    }

    #[tokio::test]
    async fn reports_an_aborted_retried_call_as_unsuccessful() {
        let produce = Produce::default();
        let finished = Finished::default();
        let callbacks = RetryCallbacks {
            on_retry_finished: on_retry_finished(&finished),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(|n| {
                if n + 1 == 1 {
                    error_message("terminated")
                } else {
                    aborted_message()
                }
            }),
            Some(&enabled()),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.stop_reason, StopReason::Aborted);
        assert_eq!(produce.times(), 2);
        assert!(finished.lock().contains(&(false, 1.0, None)));
    }

    #[tokio::test]
    async fn does_not_retry_when_policy_is_disabled() {
        let produce = Produce::default();
        let scheduled = Scheduled::default();
        let finished = Finished::default();
        let callbacks = RetryCallbacks {
            on_retry_scheduled: on_retry_scheduled(&scheduled),
            on_retry_finished: on_retry_finished(&finished),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(|_| error_message("terminated")),
            Some(&disabled()),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.stop_reason, StopReason::Error);
        assert_eq!(produce.times(), 1);
        assert!(scheduled.lock().is_empty());
        assert!(finished.lock().is_empty());
    }

    #[tokio::test]
    async fn emits_onretryattemptstart_after_backoff_before_each_retried_call() {
        let events: Arc<Mutex<Vec<String>>> = Arc::default();
        let produce = Produce::default();
        let produce_events = events.clone();
        let scheduled = Scheduled::default();
        let scheduled_calls = scheduled.clone();
        let scheduled_events = events.clone();
        let attempt_starts: Arc<Mutex<usize>> = Arc::default();
        let attempt_start_calls = attempt_starts.clone();
        let attempt_start_events = events.clone();
        let callbacks = RetryCallbacks {
            on_retry_scheduled: Some(Box::new(
                move |attempt, max_attempts, delay_ms, error_message| {
                    scheduled_events.lock().push(format!("retry:{attempt}"));
                    scheduled_calls
                        .lock()
                        .push((attempt, max_attempts, delay_ms, error_message));
                    Box::pin(async { Ok(()) })
                },
            )),
            on_retry_attempt_start: Some(Box::new(move || {
                attempt_start_events.lock().push("attempt-start".to_owned());
                *attempt_start_calls.lock() += 1;
                Box::pin(async { Ok(()) })
            })),
            ..RetryCallbacks::default()
        };
        let res = retry_assistant_call(
            produce.with(move |n| {
                produce_events.lock().push(format!("produce:{n}"));
                if n + 1 < 3 {
                    error_message("terminated")
                } else {
                    text_message("recovered")
                }
            }),
            Some(&enabled()),
            None,
            Some(&callbacks),
        )
        .await
        .unwrap();
        assert_eq!(res.content, text_content("recovered"));
        assert_eq!(scheduled.lock().len(), 2);
        assert_eq!(*attempt_starts.lock(), 2);
        assert_eq!(
            *events.lock(),
            [
                "produce:0",
                "retry:1",
                "attempt-start",
                "produce:1",
                "retry:2",
                "attempt-start",
                "produce:2",
            ]
        );
    }

    #[tokio::test]
    async fn aborts_backoff_sleep_via_signal_returns_an_aborted_message_and_emits_onretryfinished_false()
     {
        let controller = AbortController::new();
        let produce = Produce::default();
        let policy = RetryPolicy {
            enabled: true,
            max_retries: 5.0,
            base_delay_ms: 10_000.0,
            max_agent_delay_ms: None,
        };
        let finished = Finished::default();
        let callbacks = RetryCallbacks {
            on_retry_finished: on_retry_finished(&finished),
            ..RetryCallbacks::default()
        };
        let signal = controller.signal().clone();
        let p = retry_assistant_call(
            produce.with(|_| error_message("terminated")),
            Some(&policy),
            Some(&signal),
            Some(&callbacks),
        );
        // Let one error call resolve and the first backoff sleep start, then abort.
        let abort = async {
            while produce.times() == 0 {
                tokio::task::yield_now().await;
            }
            controller.abort(None);
        };
        let (res, ()) = tokio::join!(p, abort);
        let res = res.unwrap();
        assert_eq!(res.stop_reason, StopReason::Aborted);
        assert_eq!(res.error_message, None);
        assert_eq!(produce.times(), 1);
        assert!(
            finished
                .lock()
                .contains(&(false, 1.0, Some("terminated".to_owned())))
        );
    }
}
