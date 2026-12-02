//! Port of packages/ai/src/utils/overflow.ts at upstream 0b251093e.
//!
//! Deviations: the patterns are `regex` crate patterns that match what upstream's JavaScript patterns match. JavaScript
//! `\d`, `\w`, `\s` and `.` are written as explicit classes, because the `regex` crate's are Unicode-aware and its `.`
//! matches `\r`, U+2028 and U+2029. The `regex` crate has no lookaround, so the request_too_large pattern takes the
//! neighbouring character or the string's edge instead of a lookbehind and a lookahead; for `test()` that is the same.
//! Case-insensitive matching follows Unicode simple case folding, which also folds U+212A (Kelvin sign) and U+017F
//! (long s) into ASCII letters, where JavaScript's non-Unicode `/i` does not.

use std::sync::LazyLock;

use regex::Regex;

use crate::types::{AssistantMessage, StopReason};

/// JavaScript `\d`.
const D: &str = "[0-9]";
/// JavaScript `\s`.
const S: &str = pi_js::REGEX_WHITESPACE;
/// JavaScript `\w`.
const W: &str = "[A-Za-z0-9_]";
/// JavaScript `.` without the `s` flag.
const DOT: &str = r"[^\n\r\u{2028}\u{2029}]";

fn pattern(source: &str) -> Regex {
    let source = source
        .replace(r"\d", D)
        .replace(r"\s", S)
        .replace(r"\w", W)
        .replace(".*", &format!("{DOT}*"));
    Regex::new(&format!("(?i){source}")).expect("overflow pattern compiles")
}

/// Regex patterns to detect context overflow errors from different providers.
///
/// These patterns match error messages returned when the input exceeds
/// the model's context window or the provider's request byte-size limit.
///
/// Provider-specific patterns (with example error messages):
///
/// - Anthropic: "prompt is too long: 213462 tokens > 200000 maximum"
/// - Anthropic: "413 {\"error\":{\"type\":\"request_too_large\",\"message\":\"Request exceeds the maximum size\"}}"
/// - OpenAI: "Your input exceeds the context window of this model"
/// - OpenAI/LiteLLM: "Requested token count exceeds the model's maximum context length of 131072 tokens"
/// - LiteLLM pre-call check: "litellm.ContextWindowExceededError: ... Context Window exceeded for given call."
/// - OpenAI-compatible: "Input length (265330) exceeds model's maximum context length (262144)."
/// - Google: "The input token count (1196265) exceeds the maximum number of tokens allowed (1048575)"
/// - xAI: "This model's maximum prompt length is 131072 but the request contains 537812 tokens"
/// - Groq: "Please reduce the length of the messages or completion"
/// - OpenRouter: "This endpoint's maximum context length is X tokens. However, you requested about Y tokens"
/// - OpenRouter/Poolside: "Input length X exceeds the maximum allowed input length of Y tokens."
/// - Together AI: "The input (X tokens) is longer than the model's context length (Y tokens)."
/// - llama.cpp: "the request exceeds the available context size, try increasing it"
/// - LM Studio: "tokens to keep from the initial prompt is greater than the context length"
/// - GitHub Copilot: "prompt token count of X exceeds the limit of Y"
/// - GitHub Copilot: 'github-copilot API error (413): {"message":"failed to parse request","code":""}'
/// - MiniMax: "invalid params, context window exceeds limit"
/// - Kimi For Coding: "Your request exceeded model token limit: X (requested: Y)"
/// - DS4: "Prompt has X tokens, but the configured context size is Y tokens"
/// - Cerebras: "400/413 status code (no body)"
/// - OpenCode Go: '400: {..."message":"Upstream request failed: [invalid_request_error] decoded body exceeds 50331648 bytes ..."}'
/// - Mistral: "Prompt contains X tokens ... too large for model with Y maximum context length"
/// - z.ai: `{"code":"1261","message":"Prompt too long"}`, `{"code":"1261","message":"Prompt exceeds max length"}` (CN endpoint), or silent overflow via usage.input > contextWindow
/// - Xiaomi MiMo: Truncates input to fill contextWindow exactly, then returns finish_reason "length"
///   with output=0 (no room left to generate). Detected via stopReason "length" + zero output +
///   input filling the context window.
/// - DashScope/Qwen: "Range of input length should be [1, X]" (HTTP 400 invalid_parameter_error)
/// - Ollama: Some deployments truncate silently, others return errors like "prompt too long; exceeded max context length by X tokens"
static OVERFLOW_PATTERNS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    [
        r"prompt (?:is )?too long",   // Anthropic and z.ai token overflow
        r"prompt exceeds max length", // z.ai CN endpoint token overflow
        r"(?:^|[^a-z0-9_])request_too_large(?:[^a-z0-9_]|$)", // Anthropic request byte-size error code, not a longer identifier
        r"decoded body exceeds \d+ bytes", // OpenCode Go request byte-size limit, sent as HTTP 400
        r"input is too long for requested model", // Amazon Bedrock
        r"exceeds the context window",     // OpenAI (Completions & Responses API)
        r"exceeds (?:the )?(?:model'?s )?maximum context length(?: of [\d,]+ tokens?|\s*\([\d,]+\))", // OpenAI-compatible proxies (LiteLLM)
        r"context window exceeded", // LiteLLM pre-call check (ContextWindowExceededError)
        r"input token count.*exceeds the maximum", // Google (Gemini)
        r"maximum prompt length is \d+", // xAI (Grok)
        r"reduce the length of the messages", // Groq
        r"maximum context length is \d+ tokens", // OpenRouter (most backends)
        r"exceeds (?:the )?maximum allowed input length of [\d,]+ tokens?", // OpenRouter/Poolside
        r"input \(\d+ tokens\) is longer than the model'?s context length \(\d+ tokens\)", // Together AI
        r"exceeds the limit of \d+",           // GitHub Copilot
        r"exceeds the available context size", // llama.cpp server
        r"greater than the context length",    // LM Studio
        r"context window exceeds limit",       // MiniMax
        r"exceeded model token limit",         // Kimi For Coding
        r"too large for model with \d+ maximum context length", // Mistral
        r"prompt has [\d,]+ tokens?, but the configured context size is [\d,]+ tokens?", // DS4 server
        r"model_context_window_exceeded", // z.ai non-standard finish_reason surfaced as error text
        r"prompt too long; exceeded (?:max )?context length", // Ollama explicit overflow error
        r"range of input length should be", // DashScope / Qwen Token Plan
        r"context[_ ]length[_ ]exceeded", // Generic fallback
        r"too many tokens",               // Generic fallback
        r"token limit exceeded",          // Generic fallback
        // HTTP 413 means request-size overflow regardless of provider or body text.
        // Match raw SDK errors and formatProviderError's prefix, not a status mentioned in the body.
        r"^(?:[\w -]+ API error \(413\):|413(?:\s|:|$))",
    ]
    .into_iter()
    .map(pattern)
    .collect()
});

static CEREBRAS_BODYLESS_OVERFLOW_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| pattern(r"^4(?:00|13)\s*(?:status code)?\s*\(no body\)"));

/// Patterns that indicate non-overflow errors (e.g. rate limiting, server errors).
/// Error messages matching any of these are excluded from overflow detection
/// even if they also match an OVERFLOW_PATTERN.
///
/// Example: Bedrock formats throttling errors as "ThrottlingException: Too many tokens,
/// please wait before trying again." which would match the /too many tokens/i overflow
/// pattern without this exclusion.
static NON_OVERFLOW_PATTERNS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    [
        r"^(Throttling error|Service unavailable):", // AWS Bedrock non-overflow errors (human-readable prefixes from formatBedrockError)
        r"rate limit",                               // Generic rate limiting
        r"too many requests",                        // Generic HTTP 429 style
    ]
    .into_iter()
    .map(pattern)
    .collect()
});

/// JavaScript truthiness of an optional number: `undefined`, `0` and `NaN` are false.
fn truthy(value: Option<f64>) -> Option<f64> {
    value.filter(|value| *value != 0.0 && !value.is_nan())
}

/// Check if an assistant message represents a context overflow error.
///
/// This handles three cases:
/// 1. Error-based overflow: Most providers return stopReason "error" with a
///    specific error message pattern.
/// 2. Silent overflow: Some providers accept overflow requests and return
///    successfully. For these, we check if usage.input exceeds the context window.
/// 3. Length-stop overflow: Xiaomi MiMo can return "length" with zero output when
///    the input fills the context window.
///
/// ## Reliability by Provider
///
/// **Reliable detection (returns error with detectable message):**
/// - Anthropic: "prompt is too long: X tokens > Y maximum" or "request_too_large"
/// - OpenAI (Completions & Responses): "exceeds the context window", "exceeds the model's maximum context length of X tokens", or "exceeds model's maximum context length (X)"
/// - Google Gemini: "input token count exceeds the maximum"
/// - xAI (Grok): "maximum prompt length is X but request contains Y"
/// - Groq: "reduce the length of the messages"
/// - GitHub Copilot: HTTP 413 "failed to parse request" (request byte-size overflow)
/// - Cerebras: 400/413 status code (no body)
/// - OpenCode Go: HTTP 400 "decoded body exceeds X bytes" (request byte-size overflow)
/// - Mistral: "Prompt contains X tokens ... too large for model with Y maximum context length"
/// - OpenRouter (most backends): "maximum context length is X tokens"
/// - OpenRouter/Poolside: "Input length X exceeds the maximum allowed input length of Y tokens."
/// - Together AI: "The input (X tokens) is longer than the model's context length (Y tokens)."
/// - llama.cpp: "exceeds the available context size"
/// - LM Studio: "greater than the context length"
/// - Kimi For Coding: "exceeded model token limit: X (requested: Y)"
/// - DS4: "Prompt has X tokens, but the configured context size is Y tokens"
/// - DashScope/Qwen: "Range of input length should be [1, X]"
/// - z.ai: "Prompt too long"
///
/// **Unreliable detection:**
/// - z.ai: Sometimes accepts overflow silently (detectable via usage.input > contextWindow),
///   sometimes returns rate limit errors. Pass contextWindow param to detect silent overflow.
/// - Xiaomi MiMo: Truncates input to fit contextWindow then returns stopReason "length" with
///   output=0. Pass contextWindow param to detect via the "filled context + zero output" signal.
/// - Ollama: May truncate input silently for some setups, but may also return explicit
///   overflow errors that match the patterns above. Silent truncation still cannot be
///   detected here because we do not know the expected token count.
///
/// ## Custom Providers
///
/// If you've added custom models via settings.json, this function may not detect
/// overflow errors from those providers. To add support:
///
/// 1. Send a request that exceeds the model's context window
/// 2. Check the errorMessage in the response
/// 3. Create a regex pattern that matches the error
/// 4. The pattern should be added to OVERFLOW_PATTERNS in this file, or
///    check the errorMessage yourself before calling this function
///
/// `message` is the assistant message to check. `context_window` is the optional context window size for detecting
/// silent overflow (z.ai). Returns true if the message indicates a context overflow.
pub fn is_context_overflow(message: &AssistantMessage, context_window: Option<f64>) -> bool {
    // Case 1: Check error message patterns
    if message.stop_reason == StopReason::Error
        && let Some(error_message) = message.error_message.as_deref().filter(|m| !m.is_empty())
    {
        // Skip messages matching known non-overflow patterns (e.g. throttling / rate-limit)
        let is_non_overflow = NON_OVERFLOW_PATTERNS
            .iter()
            .any(|p| p.is_match(error_message));
        if !is_non_overflow {
            if OVERFLOW_PATTERNS.iter().any(|p| p.is_match(error_message)) {
                return true;
            }
            if message.provider == "cerebras"
                && CEREBRAS_BODYLESS_OVERFLOW_PATTERN.is_match(error_message)
            {
                return true;
            }
        }
    }

    // Case 2: Silent overflow (z.ai style) - successful but usage exceeds context
    if let Some(context_window) = truthy(context_window)
        && message.stop_reason == StopReason::Stop
    {
        let input_tokens = message.usage.input + message.usage.cache_read;
        if input_tokens > context_window {
            return true;
        }
    }

    // Case 3: Length-stop overflow (Xiaomi MiMo style) - server truncates oversized input
    // to fit the context window, leaving no room for output. Returns stopReason "length"
    // with output=0 and input+cacheRead filling the context window.
    if let Some(context_window) = truthy(context_window)
        && message.stop_reason == StopReason::Length
        && message.usage.output == 0.0
    {
        let input_tokens = message.usage.input + message.usage.cache_read;
        if input_tokens >= context_window * 0.99 {
            return true;
        }
    }

    false
}

/// Check whether a length stop ended below the caller or model's intended output limit.
/// Such responses may be caused by context pressure or provider-side truncation, so callers
/// can make one bounded compact-and-retry attempt. `desiredMaxOutput` must be the original
/// limit before any context-based clamping.
pub fn is_recoverable_length(message: &AssistantMessage, desired_max_output: f64) -> bool {
    message.stop_reason == StopReason::Length
        && desired_max_output > 0.0
        && message.usage.output < desired_max_output
}

/// Get the overflow patterns for testing purposes.
pub fn get_overflow_patterns() -> Vec<Regex> {
    OVERFLOW_PATTERNS.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn white_space_is_javascripts() {
        // JavaScript's `\s` takes U+FEFF and not U+0085, unlike the `regex` crate's; expected values from Node 24.
        let overflow = |message: &str| OVERFLOW_PATTERNS.iter().any(|p| p.is_match(message));
        assert!(overflow("413\u{feff}x"));
        assert!(!overflow("413\u{85}x"));
        assert!(CEREBRAS_BODYLESS_OVERFLOW_PATTERN.is_match("400\u{feff}(no body)"));
        assert!(!CEREBRAS_BODYLESS_OVERFLOW_PATTERN.is_match("400\u{85}(no body)"));
    }
}
