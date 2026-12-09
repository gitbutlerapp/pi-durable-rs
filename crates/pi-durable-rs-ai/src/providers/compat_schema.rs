//! - The schemas are `LazyLock` statics built with pi-schema's builders; their JSON equals the TypeScript pi-ai's.
//!   The property lists (`openai_completions_compat_properties`, ...) return the properties in order.
//! - The helpers that take annotations take the description and default they are called with, or return the schema
//!   for the caller to annotate.
//! - The static types are Rust types written out after the schemas. Closed string unions are enums. The types leave
//!   out the other properties the open schemas allow.
//! - `merge_compat_properties` returns its errors as `CompatSchemaError`; the `PROVIDER_COMPAT_SCHEMA` static panics
//!   with the message.
//! - `COMPAT_SCHEMAS_BY_API` is the schema JSON per API name.

use std::fmt;
use std::sync::LazyLock;

use indexmap::IndexMap;
use pi_durable_rs_schema::builders::{Property, Schema, arr, bool, nul, num, opt, str, union};
use serde::de::{self, Unexpected, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};

use crate::providers::model_schema::{MODEL_COST_SCHEMA, ModelCost};
use crate::providers::schema_builders::{
    allow_additional_properties, open_object, string_literal, string_record,
};
use crate::types::deserialize_some;

type Properties = Vec<(&'static str, Property)>;

fn session_affinity_format() -> Schema {
    union([
        string_literal("openai").into(),
        string_literal("openai-nosession").into(),
        string_literal("openrouter").into(),
    ])
}

pub static SESSION_AFFINITY_FORMAT_SCHEMA: LazyLock<Schema<SessionAffinityFormat>> =
    LazyLock::new(|| {
        session_affinity_format()
            .description(
                "Session-affinity header format used to route related requests consistently.",
            )
            .typed()
    });

fn thinking_token_budget_field() -> Schema {
    union([
        string_literal("thinking_token_budget").into(),
        string_literal("thinking_budget").into(),
        string_literal("thinking_budget_tokens").into(),
    ])
}

pub static THINKING_TOKEN_BUDGET_FIELD_SCHEMA: LazyLock<Schema<ThinkingTokenBudgetField>> =
    LazyLock::new(|| {
        thinking_token_budget_field()
        .description(r#"Top-level request field name used by OpenAI-compatible endpoints to cap reasoning tokens. "thinking_token_budget" is used by vLLM, "thinking_budget" by Qwen, DashScope, or SGLang, and "thinking_budget_tokens" by llama.cpp."#)
        .typed()
    });

pub static CHAT_TEMPLATE_KWARG_VALUE_SCHEMA: LazyLock<Schema<ChatTemplateKwargValue>> =
    LazyLock::new(|| {
        union([
            str().into(),
            num().into(),
            bool().into(),
            nul().into(),
            open_object([
                (
                    "$var",
                    union([
                        string_literal("thinking.enabled").into(),
                        string_literal("thinking.effort").into(),
                        string_literal("thinking.budget").into(),
                    ])
                    .into(),
                ),
                ("omitWhenOff", opt(bool()).into()),
            ])
            .into(),
        ])
        .typed()
    });

fn percentile_cutoffs(metric: &str) -> Schema {
    open_object([
        (
            "p50",
            opt(num().description(format!("{metric} at the 50th percentile."))).into(),
        ),
        (
            "p75",
            opt(num().description(format!("{metric} at the 75th percentile."))).into(),
        ),
        (
            "p90",
            opt(num().description(format!("{metric} at the 90th percentile."))).into(),
        ),
        (
            "p99",
            opt(num().description(format!("{metric} at the 99th percentile."))).into(),
        ),
    ])
}

pub static OPEN_ROUTER_ROUTING_SCHEMA: LazyLock<Schema<OpenRouterRouting>> = LazyLock::new(|| {
    open_object([
        (
            "allow_fallbacks",
            opt(bool().description("Whether to allow backup providers to serve requests.").default(true)).into(),
        ),
        (
            "require_parameters",
            opt(bool()
                .description("Whether to filter providers to only those that support all parameters in the request.")
                .default(false))
            .into(),
        ),
        (
            "data_collection",
            opt(union([string_literal("deny").into(), string_literal("allow").into()])
                .description(r#"Data collection setting. "allow": allow providers that may store or train on data. "deny": only use providers that do not collect user data."#)
                .default(json!("allow")))
            .into(),
        ),
        (
            "zdr",
            opt(bool().description("Whether to restrict routing to only ZDR (Zero Data Retention) endpoints.")).into(),
        ),
        (
            "enforce_distillable_text",
            opt(bool().description("Whether to restrict routing to only models that allow text distillation.")).into(),
        ),
        (
            "order",
            opt(arr(str()).description(
                "An ordered list of provider names or slugs to try in sequence, falling back to the next if unavailable.",
            ))
            .into(),
        ),
        (
            "only",
            opt(arr(str()).description("List of provider names or slugs to exclusively allow for this request."))
                .into(),
        ),
        (
            "ignore",
            opt(arr(str()).description("List of provider names or slugs to skip for this request.")).into(),
        ),
        (
            "quantizations",
            opt(arr(str()).description(r#"A list of quantization levels to filter providers by, for example ["fp16", "bf16", "fp8", "fp6", "int8", "int4", "fp4", "fp32"]."#))
                .into(),
        ),
        (
            "sort",
            opt(union([
                str().into(),
                open_object([
                    (
                        "by",
                        opt(str().description(r#"The sorting metric, such as "price", "throughput", or "latency"."#))
                            .into(),
                    ),
                    (
                        "partition",
                        opt(union([str().into(), nul().into()])
                            .description(r#"Partitioning strategy: "model" or "none"."#)
                            .default(json!("model")))
                        .into(),
                    ),
                ])
                .into(),
            ])
            .description(
                r#"Sorting strategy. Can be a string such as "price", "throughput", or "latency", or an object."#,
            ))
            .into(),
        ),
        (
            "max_price",
            opt(open_object([
                (
                    "prompt",
                    opt(union([num().into(), str().into()]).description("Price per million prompt tokens.")).into(),
                ),
                (
                    "completion",
                    opt(union([num().into(), str().into()]).description("Price per million completion tokens."))
                        .into(),
                ),
                ("image", opt(union([num().into(), str().into()]).description("Price per image.")).into()),
                ("audio", opt(union([num().into(), str().into()]).description("Price per audio unit.")).into()),
                ("request", opt(union([num().into(), str().into()]).description("Price per request.")).into()),
            ])
            .description("Maximum price per million tokens in USD."))
            .into(),
        ),
        (
            "preferred_min_throughput",
            opt(union([num().into(), percentile_cutoffs("Minimum tokens per second").into()])
                .description("Preferred minimum throughput in tokens per second. A number applies to p50."))
            .into(),
        ),
        (
            "preferred_max_latency",
            opt(union([num().into(), percentile_cutoffs("Maximum latency in seconds").into()])
                .description("Preferred maximum latency in seconds. A number applies to p50."))
            .into(),
        ),
    ])
    .description(
        "OpenRouter provider routing preferences. Controls which upstream providers OpenRouter routes requests to. Sent as the provider field in the OpenRouter API request body. See https://openrouter.ai/docs/guides/routing/provider-selection.",
    )
    .typed()
});

pub static VERCEL_GATEWAY_ROUTING_SCHEMA: LazyLock<Schema<VercelGatewayRouting>> = LazyLock::new(
    || {
        open_object([
        (
            "only",
            opt(arr(str()).description(
                r#"List of provider slugs to exclusively use for this request, for example ["bedrock", "anthropic"]."#,
            ))
            .into(),
        ),
        (
            "order",
            opt(arr(str())
                .description(r#"List of provider slugs to try in order, for example ["anthropic", "openai"]."#))
            .into(),
        ),
    ])
    .description(
        "Vercel AI Gateway routing preferences. Controls which upstream providers the gateway routes requests to. See https://vercel.com/docs/ai-gateway/models-and-providers/provider-options.",
    )
    .typed()
    },
);

pub static ANTHROPIC_ALLOWED_FALLBACK_MODEL_SCHEMA: LazyLock<
    Schema<AnthropicAllowedFallbackModel>,
> = LazyLock::new(|| {
    open_object([
        ("provider", str().min_length(1).into()),
        ("model", str().min_length(1).into()),
        ("cost", MODEL_COST_SCHEMA.clone().into()),
    ])
    .description("An Anthropic server-side refusal fallback model with local pricing metadata.")
    .typed()
});

/// `optionalCompatBoolean({ description, default })`.
fn optional_compat_boolean(description: &str, default: Option<bool>) -> Property {
    let schema = bool().description(description);
    match default {
        Some(default) => opt(schema.default(default)).into(),
        None => opt(schema).into(),
    }
}

/// `optionalSessionAffinityFormat({ description })`.
fn optional_session_affinity_format(description: &str) -> Property {
    opt(session_affinity_format().description(description)).into()
}

/// `optionalPromptCacheKeyMode({ description })`.
fn optional_prompt_cache_key_mode(description: &str) -> Property {
    opt(union([
        string_literal("auto").into(),
        string_literal("enabled").into(),
        string_literal("disabled").into(),
    ])
    .description(description))
    .into()
}

const TEMPERATURE_DESCRIPTION: &str =
    "Whether the model accepts the temperature request field. When false, temperature is omitted.";

/// The `supportsTemperature` property, with `catalog_note` after its description.
fn supports_temperature_property(catalog_note: Option<&str>) -> Property {
    let description = match catalog_note {
        Some(note) => format!("{TEMPERATURE_DESCRIPTION} {note}"),
        None => TEMPERATURE_DESCRIPTION.to_owned(),
    };
    optional_compat_boolean(&description, Some(true))
}

/// OpenAI GPT-5.1+ and GPT-6 models accept temperature only with reasoning effort none.
fn openai_supports_temperature(description: &str) -> Property {
    opt(union([bool().into(), string_literal("effort-none").into()])
        .description(description)
        .default(Value::Bool(true)))
    .into()
}

static OPENAI_TEMPERATURE_DESCRIPTION: LazyLock<String> = LazyLock::new(|| {
    format!(
        r#"{TEMPERATURE_DESCRIPTION} "effort-none" sends it only when the request's reasoning effort is none, as OpenAI GPT-5.1+ and GPT-6 models require, and not when the request sends no effort. The generated catalog sets "effort-none" for OpenAI GPT-5.1+ and GPT-6 models, and false for the first GPT-5 models and o-series models."#
    )
});

fn openai_completions_compat_properties() -> Properties {
    vec![
        (
            "supportsStore",
            opt(bool().description("Whether the provider supports the store field. Default: auto-detected from URL."))
                .into(),
        ),
        (
            "supportsDeveloperRole",
            optional_compat_boolean(
                "Whether to send system messages of reasoning models (the system prompt and mid-conversation system messages) with the developer role instead of system. Default: true only for api.openai.com.",
                None,
            ),
        ),
        (
            "supportsReasoningEffort",
            opt(bool().description("Whether the provider supports reasoning_effort. Default: auto-detected from URL."))
                .into(),
        ),
        (
            "supportsUsageInStreaming",
            opt(bool()
                .description(
                    "Whether the provider supports stream_options.include_usage for token usage in streaming responses.",
                )
                .default(true))
            .into(),
        ),
        (
            "supportsFinishReason",
            opt(bool()
                .description(
                    "Whether streamed responses include finish_reason. When false, pi infers stop or toolUse when the stream ends.",
                )
                .default(true))
            .into(),
        ),
        (
            "maxTokensField",
            opt(union([string_literal("max_completion_tokens").into(), string_literal("max_tokens").into()])
                .description("Which field to use for max tokens. Default: auto-detected from URL."))
            .into(),
        ),
        (
            "requiresToolResultName",
            opt(bool().description("Whether tool results require the name field. Default: auto-detected from URL."))
                .into(),
        ),
        (
            "requiresAssistantAfterToolResult",
            opt(bool().description(
                "Whether a user message after tool results requires an assistant message in between. Default: auto-detected from URL.",
            ))
            .into(),
        ),
        (
            "requiresNonNullAssistantContent",
            opt(bool().description(r#"Whether replayed assistant messages with no text (e.g. tool-call-only messages) must send "" instead of null content. Default: false."#))
                .into(),
        ),
        (
            "requiresToolsWithToolHistory",
            opt(bool().description(r#"Whether requests without tools must send "tools": [] when the conversation contains tool calls or tool results. Needed by some proxies in front of Anthropic, such as older LiteLLM versions. Default: false, the field is omitted."#))
                .into(),
        ),
        (
            "requiresThinkingAsText",
            opt(bool().description(
                "Whether thinking blocks must be converted to text blocks with <thinking> delimiters. Default: auto-detected from URL.",
            ))
            .into(),
        ),
        (
            "requiresReasoningContentOnAssistantMessages",
            opt(bool().description(
                "Whether all replayed assistant messages must include an empty reasoning_content field when reasoning is enabled. Default: auto-detected from URL.",
            ))
            .into(),
        ),
        (
            "thinkingFormat",
            opt(union([
                string_literal("openai").into(),
                string_literal("openrouter").into(),
                string_literal("deepseek").into(),
                // Deprecated alias: keep existing models.json files valid now that Ant Ling uses the DeepSeek toggle.
                string_literal("ant-ling").into(),
                string_literal("together").into(),
                string_literal("baseten").into(),
                string_literal("zai").into(),
                string_literal("qwen").into(),
                string_literal("chat-template").into(),
                string_literal("qwen-chat-template").into(),
                string_literal("string-thinking").into(),
            ])
            .description(r#"Format for reasoning or thinking parameters. When omitted, Pi auto-detects the format from the provider URL. "openai" uses reasoning_effort, "openrouter" uses reasoning.effort, "deepseek" (deprecated alias: "ant-ling") uses thinking.type plus reasoning_effort when supported, "together" uses reasoning.enabled plus reasoning_effort when supported, "baseten" uses configurable chat_template_args plus reasoning_effort when supported, "zai" uses thinking.type, "qwen" uses top-level enable_thinking, "qwen-chat-template" uses chat_template_kwargs.enable_thinking and preserve_thinking, "chat-template" uses configurable chat_template_kwargs, and "string-thinking" uses top-level thinking."#))
            .into(),
        ),
        (
            "chatTemplateKwargs",
            opt(string_record(CHAT_TEMPLATE_KWARG_VALUE_SCHEMA.clone()).description(r#"Kwargs sent as chat_template_kwargs when thinkingFormat is "chat-template". Use $var with "thinking.enabled", "thinking.effort", or "thinking.budget" for pi-controlled values."#))
                .into(),
        ),
        (
            "chatTemplateArgs",
            opt(string_record(CHAT_TEMPLATE_KWARG_VALUE_SCHEMA.clone()).description(r#"Arguments sent as chat_template_args when thinkingFormat is "baseten". Use $var with "thinking.enabled", "thinking.effort", or "thinking.budget" for pi-controlled values."#))
                .into(),
        ),
        ("openRouterRouting", opt(OPEN_ROUTER_ROUTING_SCHEMA.clone()).into()),
        ("vercelGatewayRouting", opt(VERCEL_GATEWAY_ROUTING_SCHEMA.clone()).into()),
        (
            "zaiToolStream",
            opt(bool()
                .description("Whether z.ai supports top-level tool_stream for streaming tool call deltas.")
                .default(false))
            .into(),
        ),
        (
            "thinkingTokenBudgetField",
            opt(thinking_token_budget_field().description(r#"Top-level request field used to cap reasoning tokens from thinkingBudgets. Reasoning and the answer share max_tokens on these endpoints. "thinking_token_budget" is vLLM, "thinking_budget" is Qwen, DashScope, or SGLang, and "thinking_budget_tokens" is llama.cpp. Off by default and not set on the generated catalog."#))
                .into(),
        ),
        (
            "supportsThinkingTokenBudget",
            opt(bool()
                .description(r#"Alias for thinkingTokenBudgetField: "thinking_token_budget" (vLLM). Prefer thinkingTokenBudgetField."#)
                .default(false))
            .into(),
        ),
        (
            "supportsOpenAIGrammarTools",
            optional_compat_boolean(
                "Whether the provider supports OpenAI custom tools with Lark or regex grammar formats. When false, grammar-constrained tools fall back to normal function tools. The generated catalog enables this for capable models.",
                Some(false),
            ),
        ),
        (
            "supportsMidConvoSystemMessages",
            optional_compat_boolean(
                "Whether the exact model accepts system or developer messages after the conversation has started. When false, later system messages are folded into the leading system message. The generated catalog enables this for verified models.",
                Some(false),
            ),
        ),
        (
            "supportsMidConvoToolAdditions",
            opt(bool()
                .description(
                    "Whether system messages can introduce additional tools mid-conversation. Requires supportsMidConvoSystemMessages. The generated catalog enables this for capable models.",
                )
                .default(false))
            .into(),
        ),
        (
            "supportsStrictMode",
            optional_compat_boolean(
                "Whether the provider supports the strict field in tool definitions. Generated capable models enable it explicitly.",
                Some(false),
            ),
        ),
        (
            "cacheControlFormat",
            opt(string_literal("anthropic").description(
                "Cache control convention for prompt caching. Anthropic applies cache_control markers to the system prompt, last tool definition, and last user, assistant, or tool-result text content.",
            ))
            .into(),
        ),
        (
            "sendSessionAffinityHeaders",
            optional_compat_boolean(
                "Whether to send session-affinity data from options.sessionId. Default: true for OpenRouter endpoints, false otherwise.",
                None,
            ),
        ),
        (
            "sessionAffinityFormat",
            optional_session_affinity_format(
                "Session-affinity header format. openai sends session_id, x-client-request-id, and x-session-affinity; openai-nosession sends x-client-request-id and x-session-affinity; openrouter sends x-session-id. Does not affect prompt_cache_key. Default: auto-detected.",
            ),
        ),
        (
            "promptCacheKeyMode",
            optional_prompt_cache_key_mode(
                "Controls the prompt_cache_key request field. auto sends it to api.openai.com, or with long cache retention when supportsLongCacheRetention is true; enabled sends it whenever caching is active, for compatible proxies; disabled never sends it. Default: auto.",
            ),
        ),
        (
            "supportsLongCacheRetention",
            optional_compat_boolean(
                r#"Whether the provider supports long prompt cache retention (prompt_cache_retention: "24h" or Anthropic-style cache_control.ttl: "1h", depending on format). Default: auto-detected from provider and URL."#,
                None,
            ),
        ),
        (
            "supportsTemperature",
            openai_supports_temperature(&OPENAI_TEMPERATURE_DESCRIPTION),
        ),
        (
            "vllmPriority",
            opt(num().description(
                "vLLM scheduler priority sent as the top-level priority request field. Lower values are handled earlier and the server default is 0. Only meaningful with --scheduling-policy priority. Off by default and not set on the generated catalog.",
            ))
            .into(),
        ),
    ]
}

pub static OPENAI_COMPLETIONS_COMPAT_SCHEMA: LazyLock<Schema<OpenAICompletionsCompat>> =
    LazyLock::new(|| {
        allow_additional_properties(open_object(openai_completions_compat_properties()).description(
        "Compatibility settings for OpenAI-compatible completions APIs. Use this to override URL-based auto-detection for custom providers.",
    ))
    .typed()
    });

fn openai_responses_compat_properties() -> Properties {
    vec![
        (
            "supportsDeveloperRole",
            optional_compat_boolean("Whether the provider supports the developer role instead of system.", Some(true)),
        ),
        (
            "supportsMidConvoSystemMessages",
            optional_compat_boolean(
                "Whether the exact model accepts developer or system messages after the conversation has started. When false, later system messages are folded into the leading system message. The generated catalog enables this for verified models.",
                Some(false),
            ),
        ),
        (
            "sessionAffinityFormat",
            optional_session_affinity_format(
                "Session-affinity header format. openai sends session-id and x-client-request-id; openai-nosession sends x-client-request-id; openrouter sends x-session-id. Does not affect prompt_cache_key. Default: auto-detected.",
            ),
        ),
        (
            "promptCacheKeyMode",
            optional_prompt_cache_key_mode(
                "Controls the prompt_cache_key request field. auto and enabled send it whenever caching is active; disabled never sends it, for compatible proxies that reject it. Default: auto.",
            ),
        ),
        (
            "supportsLongCacheRetention",
            optional_compat_boolean(
                r#"Whether the provider supports long prompt cache retention. This uses prompt_cache_options.ttl: "30m" on GPT-5.6+ and prompt_cache_retention: "24h" on earlier models."#,
                Some(true),
            ),
        ),
        (
            "supportsStrictMode",
            optional_compat_boolean(
                "Whether the provider supports strict JSON-schema function tools. Defaults are API-specific; generated OpenAI models enable it explicitly.",
                None,
            ),
        ),
        (
            "supportsOpenAIGrammarTools",
            optional_compat_boolean(
                "Whether to emit OpenAI custom tools with Lark or regex grammar formats. When false, grammar-constrained tools fall back to normal function tools. The generated catalog enables this for capable models.",
                Some(false),
            ),
        ),
        (
            "supportsAdditionalTools",
            opt(bool()
                .description("Whether the model supports message-anchored additional_tools input items.")
                .default(false))
            .into(),
        ),
        (
            "supportsToolSearch",
            opt(bool()
                .description("Whether the model supports client-executed tool search for transcript-anchored additions.")
                .default(false))
            .into(),
        ),
        (
            "supportsExplicitPromptCacheMode",
            opt(bool()
                .description("Whether the model accepts prompt_cache_options. Older OpenAI models reject the parameter.")
                .default(false))
            .into(),
        ),
        (
            "supportsMidConvoEffort",
            opt(bool()
                .description(
                    "Whether thinking level changes are sent as configuration_update input items instead of changing reasoning.effort, so a change keeps the prompt cache. Used by the openai-responses and openai-codex-responses APIs, and ignored with Sign in with ChatGPT on the openai provider.",
                )
                .default(false))
            .into(),
        ),
        (
            "supportsMaxOutputTokens",
            opt(bool()
                .description("Whether the provider accepts max_output_tokens. Some Codex-protocol gateways reject it.")
                .default(true))
            .into(),
        ),
        (
            "supportsTemperature",
            openai_supports_temperature(&format!(
                "{} Ignored by openai-codex-responses, which never sends temperature because the ChatGPT Codex backend rejects it.",
                *OPENAI_TEMPERATURE_DESCRIPTION
            )),
        ),
    ]
}

pub static OPENAI_RESPONSES_COMPAT_SCHEMA: LazyLock<Schema<OpenAIResponsesCompat>> =
    LazyLock::new(|| {
        allow_additional_properties(
            open_object(openai_responses_compat_properties())
                .description("Compatibility settings for OpenAI Responses APIs."),
        )
        .typed()
    });

fn anthropic_messages_compat_properties() -> Properties {
    vec![
        (
            "supportsEagerToolInputStreaming",
            opt(bool()
                .description(
                    "Whether the provider accepts per-tool eager_input_streaming. When false, the Anthropic provider omits tools[].eager_input_streaming and sends the legacy fine-grained-tool-streaming-2025-05-14 beta header for tool-enabled requests.",
                )
                .default(true))
            .into(),
        ),
        (
            "supportsLongCacheRetention",
            optional_compat_boolean(
                "Whether the provider supports Anthropic long cache retention through cache_control.ttl.",
                Some(true),
            ),
        ),
        (
            "sendSessionAffinityHeaders",
            optional_compat_boolean(
                "Whether to send x-session-affinity from options.sessionId when caching is enabled. Required for providers like Fireworks that use session affinity for prompt cache routing; requests to the same replica maximize cache hits. Default: true for OpenRouter endpoints, false otherwise.",
                None,
            ),
        ),
        (
            "sessionAffinityFormat",
            opt(string_literal("openrouter").description(
                "Session-affinity format. openrouter sends x-session-id; when unset, sends x-session-affinity.",
            ))
            .into(),
        ),
        (
            "supportsCacheControlOnTools",
            opt(bool()
                .description(
                    "Whether the provider supports Anthropic-style cache_control markers on tool definitions. When false, cache_control is omitted from tool parameters. Some Anthropic-compatible providers, such as Fireworks, do not support this field on tools and may reject or ignore it.",
                )
                .default(true))
            .into(),
        ),
        (
            "supportsTemperature",
            supports_temperature_property(Some(
                "The generated catalog disables it for Claude Opus 4.7+, Sonnet 5, and Haiku 5.5, and for OpenAI GPT-5+ and o-series models on Anthropic-compatible gateways.",
            )),
        ),
        (
            "forceAdaptiveThinking",
            opt(bool()
                .description(
                    "Whether to force adaptive thinking (thinking.type: adaptive plus output_config.effort) regardless of model ID. Built-in models that require adaptive thinking set this in generated metadata. Custom Anthropic-compatible providers can set this to true for any model whose upstream requires the adaptive format. Set false to opt out on overridden built-in models.",
                )
                .default(false))
            .into(),
        ),
        (
            "allowEmptySignature",
            opt(bool()
                .description("Whether to replay empty thinking signatures instead of converting thinking to text.")
                .default(false))
            .into(),
        ),
        (
            "supportsStrictTools",
            opt(bool()
                .description(
                    "Whether the provider supports Anthropic strict tool schemas. Generated Anthropic models enable it explicitly.",
                )
                .default(false))
            .into(),
        ),
        (
            "supportsMidConvoEffort",
            opt(bool()
                .description(
                    "Whether the exact model transport supports effort-only system messages and thinking binding controls.",
                )
                .default(false))
            .into(),
        ),
        (
            "supportsMidConvoSystemMessages",
            optional_compat_boolean(
                "Whether the exact model accepts system-role messages inside the conversation. When false, later system messages are folded into the top-level system prompt.",
                Some(false),
            ),
        ),
        (
            "supportsMidConvoToolChanges",
            opt(bool()
                .description(
                    "Whether the exact model accepts mid-conversation tool_addition and tool_removal blocks. Requires supportsMidConvoSystemMessages.",
                )
                .default(false))
            .into(),
        ),
        (
            "supportsMessageThreads",
            optional_compat_boolean(
                "Whether the endpoint supports Anthropic message threads, which let a request with a session id send only the new messages and continue from the previous reply. Default: true for a baseUrl on api.anthropic.com, false otherwise. Set true for gateways that forward the thread request field.",
                None,
            ),
        ),
        (
            "allowedFallbackModels",
            opt(arr(ANTHROPIC_ALLOWED_FALLBACK_MODEL_SCHEMA.clone()).max_items(3).description(
                "Models Anthropic accepts for server-side refusal fallback, with local pricing metadata for returned fallback responses. When absent or empty, callers must omit fallbacks; Anthropic rejects the field for models with no permitted fallback targets.",
            ))
            .into(),
        ),
    ]
}

pub static ANTHROPIC_MESSAGES_COMPAT_SCHEMA: LazyLock<Schema<AnthropicMessagesCompat>> =
    LazyLock::new(|| {
        allow_additional_properties(
            open_object(anthropic_messages_compat_properties())
                .description("Compatibility settings for Anthropic Messages-compatible APIs."),
        )
        .typed()
    });

fn bedrock_compat_properties() -> Properties {
    vec![
        (
            "supportsStrictMode",
            optional_compat_boolean(
                "Whether the model supports Bedrock strict tool schemas.",
                Some(false),
            ),
        ),
        (
            "supportsReasoningReplay",
            optional_compat_boolean(
                "Whether the model accepts reasoning blocks from earlier assistant messages. When false, earlier reasoning is not sent back. The generated catalog disables this for Kimi K3 models, which fail on Converse when it is sent.",
                Some(true),
            ),
        ),
        (
            "supportsTemperature",
            supports_temperature_property(Some(
                "The generated catalog disables it for Claude Opus 4.7+, Sonnet 5, and Haiku 5.5, and for OpenAI GPT-5+ and o-series models.",
            )),
        ),
    ]
}

pub static BEDROCK_COMPAT_SCHEMA: LazyLock<Schema<BedrockCompat>> = LazyLock::new(|| {
    allow_additional_properties(
        open_object(bedrock_compat_properties())
            .description("Compatibility settings for Amazon Bedrock models."),
    )
    .typed()
});

fn mistral_conversations_compat_properties() -> Properties {
    vec![
        (
            "supportsMidConvoSystemMessages",
            optional_compat_boolean(
                "Whether the exact model accepts system messages after the conversation has started. When false, later system messages are folded into the leading system message.",
                Some(false),
            ),
        ),
        (
            "supportsStrictMode",
            optional_compat_boolean(
                "Whether the model supports strict (schema-constrained) function tools.",
                Some(false),
            ),
        ),
        ("supportsTemperature", supports_temperature_property(None)),
    ]
}

pub static MISTRAL_CONVERSATIONS_COMPAT_SCHEMA: LazyLock<Schema<MistralConversationsCompat>> =
    LazyLock::new(|| {
        allow_additional_properties(
            open_object(mistral_conversations_compat_properties())
                .description("Compatibility settings for the Mistral chat API."),
        )
        .typed()
    });

fn google_compat_properties() -> Properties {
    vec![
        (
            "supportsStrictMode",
            optional_compat_boolean(
                "Whether the model enforces strict tools through Gemini's VALIDATED function-calling mode. Default: true for model IDs containing gemini-3 or a later version, such as gemini-3-pro or vendor-gemini-4-argon, false otherwise. Set true for Gemini 3+ models served under IDs without the version.",
                None,
            ),
        ),
        ("supportsTemperature", supports_temperature_property(None)),
    ]
}

pub static GOOGLE_COMPAT_SCHEMA: LazyLock<Schema<GoogleCompat>> = LazyLock::new(|| {
    allow_additional_properties(
        open_object(google_compat_properties())
            .description("Compatibility settings for the Google Generative AI and Vertex APIs."),
    )
    .typed()
});

fn system_one_compat_properties() -> Properties {
    vec![
        (
            "imageInput",
            opt(union([
                string_literal("assets").into(),
                string_literal("images").into(),
                string_literal("state-image-urls").into(),
            ])
            .description(r#"How the service takes classifier images. "assets" sends TypeSafe's assets map (PNG and JPEG) and references the images from the state, as TypeSafe and Jev on Workers AI expect. "images" sends Clef's images list of data URLs (PNG, JPEG, and WebP, at most four), as Clef on Workers AI expects. "state-image-urls" places image_url parts before the state, as OpenRouter expects; OpenRouter drops assets without an error. Auto-detected from the provider, baseUrl, and model ID. Classifier models read it from the provider-level compat; models and modelOverrides entries apply to chat models only."#))
            .into(),
        ),
        (
            "sendImageOptInHeader",
            optional_compat_boolean(
                "Whether requests with images send the TypeSafe-Danger-Zone-Images: true header, which TypeSafe's own API requires for its experimental image input. Defaults to true for the typesafe-system-one API unless the model is detected as OpenRouter.",
                None,
            ),
        ),
    ]
}

pub static SYSTEM_ONE_COMPAT_SCHEMA: LazyLock<Schema<SystemOneCompat>> = LazyLock::new(|| {
    allow_additional_properties(
        open_object(system_one_compat_properties())
            .description("Compatibility settings for System One classifier APIs."),
    )
    .typed()
});

fn provider_compat_property_overrides() -> Properties {
    vec![
        (
            "supportsDeveloperRole",
            optional_compat_boolean(
                "Whether the provider supports the developer role instead of system. Defaults are API-specific.",
                None,
            ),
        ),
        (
            "supportsMidConvoSystemMessages",
            optional_compat_boolean(
                "Whether the exact model accepts system or developer messages after the conversation has started. When false, later system messages are folded into the leading system message.",
                Some(false),
            ),
        ),
        (
            "sessionAffinityFormat",
            optional_session_affinity_format(
                "Session-affinity header format. Defaults are API-specific or auto-detected.",
            ),
        ),
        (
            "promptCacheKeyMode",
            optional_prompt_cache_key_mode(
                "Controls the prompt_cache_key request field for openai-completions and openai-responses: auto keeps each API's default, enabled sends it whenever caching is active, disabled never sends it. Default: auto.",
            ),
        ),
        (
            "supportsMidConvoEffort",
            optional_compat_boolean(
                "Whether thinking level changes are sent inside the conversation instead of changing the request's effort, so a change keeps the prompt cache. Used by the anthropic-messages, openai-responses, and openai-codex-responses APIs.",
                Some(false),
            ),
        ),
        (
            "supportsLongCacheRetention",
            optional_compat_boolean(
                "Whether the provider supports long prompt cache retention. Defaults are API-specific or auto-detected.",
                None,
            ),
        ),
        (
            "supportsStrictMode",
            optional_compat_boolean(
                "Whether the provider supports strict tool schemas. Defaults are API-specific.",
                None,
            ),
        ),
        (
            "supportsOpenAIGrammarTools",
            optional_compat_boolean(
                "Whether the provider supports OpenAI custom tools with Lark or regex grammar formats. When false, grammar-constrained tools fall back to normal function tools.",
                Some(false),
            ),
        ),
        (
            "sendSessionAffinityHeaders",
            optional_compat_boolean(
                "Whether to send session-affinity data from options.sessionId. Defaults are API-specific.",
                None,
            ),
        ),
        (
            "supportsTemperature",
            openai_supports_temperature(
                r#"Whether the model accepts the temperature request field. When false, temperature is omitted. "effort-none" sends it only when the request sends reasoning effort none on the openai-completions, openai-responses, and azure-openai-responses APIs, and acts as false on other APIs."#,
            ),
        ),
    ]
}

/// Why `merge_compat_properties` refused its groups.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompatSchemaError {
    #[error("Duplicate compatibility schema property requires an override: {0}")]
    DuplicateRequiresOverride(String),
    #[error("Compatibility schema override does not resolve a duplicate property: {0}")]
    OverrideWithoutDuplicate(String),
}

/// Provider-level models.json compatibility is API-agnostic, so it needs one superset. Every duplicate property
/// requires explicit generic metadata, while API-specific schemas retain their own defaults and descriptions.
fn merge_compat_properties(
    property_groups: Vec<Properties>,
    overrides: Properties,
) -> Result<Properties, CompatSchemaError> {
    let mut merged: IndexMap<&'static str, Property> = IndexMap::new();
    let mut duplicate_names: Vec<&'static str> = Vec::new();

    for properties in property_groups {
        for (name, schema) in properties {
            if merged.contains_key(name) {
                duplicate_names.push(name);
                if !overrides
                    .iter()
                    .any(|(override_name, _)| *override_name == name)
                {
                    return Err(CompatSchemaError::DuplicateRequiresOverride(
                        name.to_owned(),
                    ));
                }
            }
            merged.insert(name, schema);
        }
    }

    for (name, _) in &overrides {
        if !duplicate_names.contains(name) {
            return Err(CompatSchemaError::OverrideWithoutDuplicate(
                (*name).to_owned(),
            ));
        }
    }

    for (name, schema) in overrides {
        merged.insert(name, schema);
    }
    Ok(merged.into_iter().collect())
}

/// Compatibility schema for each API whose models accept compat. Mirrors the compat type of Model.
pub static COMPAT_SCHEMAS_BY_API: LazyLock<IndexMap<&'static str, &'static Value>> =
    LazyLock::new(|| {
        IndexMap::from([
            ("openai-completions", &**OPENAI_COMPLETIONS_COMPAT_SCHEMA),
            ("openai-responses", &**OPENAI_RESPONSES_COMPAT_SCHEMA),
            ("azure-openai-responses", &**OPENAI_RESPONSES_COMPAT_SCHEMA),
            ("openai-codex-responses", &**OPENAI_RESPONSES_COMPAT_SCHEMA),
            ("anthropic-messages", &**ANTHROPIC_MESSAGES_COMPAT_SCHEMA),
            ("bedrock-converse-stream", &**BEDROCK_COMPAT_SCHEMA),
            (
                "mistral-conversations",
                &**MISTRAL_CONVERSATIONS_COMPAT_SCHEMA,
            ),
            ("google-generative-ai", &**GOOGLE_COMPAT_SCHEMA),
            ("google-vertex", &**GOOGLE_COMPAT_SCHEMA),
            ("typesafe-system-one", &**SYSTEM_ONE_COMPAT_SCHEMA),
            (
                "cloudflare-workers-ai-system-one",
                &**SYSTEM_ONE_COMPAT_SCHEMA,
            ),
        ])
    });

fn provider_compat_properties() -> Properties {
    merge_compat_properties(
        vec![
            openai_completions_compat_properties(),
            openai_responses_compat_properties(),
            anthropic_messages_compat_properties(),
            bedrock_compat_properties(),
            mistral_conversations_compat_properties(),
            google_compat_properties(),
            system_one_compat_properties(),
        ],
        provider_compat_property_overrides(),
    )
    .unwrap_or_else(|error| panic!("{error}"))
}

pub static PROVIDER_COMPAT_SCHEMA: LazyLock<Schema<ProviderCompat>> = LazyLock::new(|| {
    allow_additional_properties(
        open_object(provider_compat_properties())
            .description("Provider and model compatibility overrides."),
    )
    .typed()
});

// Static types.

/// `string | number | boolean | null | { $var, omitWhenOff? }`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ChatTemplateKwargValue {
    String(String),
    Number(f64),
    Bool(bool),
    Null,
    Var(ChatTemplateVar),
}

/// A pi-controlled value of a chat template kwarg.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatTemplateVar {
    #[serde(rename = "$var")]
    pub var: ChatTemplateVarName,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub omit_when_off: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChatTemplateVarName {
    #[serde(rename = "thinking.enabled")]
    ThinkingEnabled,
    #[serde(rename = "thinking.effort")]
    ThinkingEffort,
    #[serde(rename = "thinking.budget")]
    ThinkingBudget,
}

/// Top-level request field used to cap reasoning tokens on OpenAI-compatible servers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingTokenBudgetField {
    ThinkingTokenBudget,
    ThinkingBudget,
    ThinkingBudgetTokens,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SessionAffinityFormat {
    Openai,
    OpenaiNosession,
    Openrouter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpenRouterDataCollection {
    Deny,
    Allow,
}

/// `string | { by?, partition? }`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OpenRouterSort {
    Strategy(String),
    Options(OpenRouterSortOptions),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenRouterSortOptions {
    /// The sorting metric, such as "price", "throughput", or "latency".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// Partitioning strategy: "model" or "none". `Some(None)` is `null`.
    #[serde(
        default,
        deserialize_with = "deserialize_some",
        skip_serializing_if = "Option::is_none"
    )]
    pub partition: Option<Option<String>>,
}

/// `number | string`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NumberOrString {
    Number(f64),
    String(String),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenRouterMaxPrice {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<NumberOrString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion: Option<NumberOrString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<NumberOrString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio: Option<NumberOrString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<NumberOrString>,
}

/// `percentileCutoffs(metric)`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PercentileCutoffs {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p75: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p90: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99: Option<f64>,
}

/// `number | percentileCutoffs(metric)`. A number applies to p50.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NumberOrPercentileCutoffs {
    Number(f64),
    Cutoffs(PercentileCutoffs),
}

/// OpenRouter provider routing preferences.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenRouterRouting {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_fallbacks: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub require_parameters: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_collection: Option<OpenRouterDataCollection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub zdr: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforce_distillable_text: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub only: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignore: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantizations: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort: Option<OpenRouterSort>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_price: Option<OpenRouterMaxPrice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preferred_min_throughput: Option<NumberOrPercentileCutoffs>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preferred_max_latency: Option<NumberOrPercentileCutoffs>,
}

/// Vercel AI Gateway routing preferences.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VercelGatewayRouting {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub only: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order: Option<Vec<String>>,
}

/// An Anthropic server-side refusal fallback model with local pricing metadata.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AnthropicAllowedFallbackModel {
    pub provider: String,
    pub model: String,
    pub cost: ModelCost,
}

/// `maxTokensField`: which field to use for max tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaxTokensField {
    MaxCompletionTokens,
    MaxTokens,
}

/// `thinkingFormat`: format for reasoning or thinking parameters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ThinkingFormat {
    Openai,
    Openrouter,
    Deepseek,
    /// Deprecated alias of `Deepseek`.
    AntLing,
    Together,
    Baseten,
    Zai,
    Qwen,
    ChatTemplate,
    QwenChatTemplate,
    StringThinking,
}

/// `cacheControlFormat`: cache control convention for prompt caching.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheControlFormat {
    Anthropic,
}

/// `promptCacheKeyMode`: controls the prompt_cache_key request field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PromptCacheKeyMode {
    Auto,
    Enabled,
    Disabled,
}

/// The `sessionAffinityFormat` of Anthropic Messages-compatible APIs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AnthropicSessionAffinityFormat {
    Openrouter,
}

/// `supportsTemperature` of the OpenAI Completions and Responses APIs, in JSON `true`, `false` or `"effort-none"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SupportsTemperature {
    /// `true`: temperature is sent.
    Supported,
    /// `false`: temperature is omitted.
    Unsupported,
    /// `"effort-none"`: temperature is sent only when the request's reasoning effort is none.
    EffortNone,
}

const EFFORT_NONE: &str = "effort-none";

impl Serialize for SupportsTemperature {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            SupportsTemperature::Supported => serializer.serialize_bool(true),
            SupportsTemperature::Unsupported => serializer.serialize_bool(false),
            SupportsTemperature::EffortNone => serializer.serialize_str(EFFORT_NONE),
        }
    }
}

impl<'de> Deserialize<'de> for SupportsTemperature {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<SupportsTemperature, D::Error> {
        deserializer.deserialize_any(SupportsTemperatureVisitor)
    }
}

struct SupportsTemperatureVisitor;

impl Visitor<'_> for SupportsTemperatureVisitor {
    type Value = SupportsTemperature;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "a boolean or \"{EFFORT_NONE}\"")
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<SupportsTemperature, E> {
        Ok(if value {
            SupportsTemperature::Supported
        } else {
            SupportsTemperature::Unsupported
        })
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<SupportsTemperature, E> {
        if value == EFFORT_NONE {
            Ok(SupportsTemperature::EffortNone)
        } else {
            Err(E::invalid_value(Unexpected::Str(value), &self))
        }
    }
}

/// `imageInput`: how a System One service takes classifier images.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SystemOneImageInput {
    Assets,
    Images,
    StateImageUrls,
}

/// Compatibility settings for OpenAI-compatible completions APIs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenAICompletionsCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_store: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_developer_role: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_effort: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_usage_in_streaming: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_finish_reason: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens_field: Option<MaxTokensField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_tool_result_name: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_assistant_after_tool_result: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_non_null_assistant_content: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_tools_with_tool_history: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_thinking_as_text: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_reasoning_content_on_assistant_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_format: Option<ThinkingFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_template_kwargs: Option<IndexMap<String, ChatTemplateKwargValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_template_args: Option<IndexMap<String, ChatTemplateKwargValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_router_routing: Option<OpenRouterRouting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vercel_gateway_routing: Option<VercelGatewayRouting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub zai_tool_stream: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_thinking_token_budget: Option<bool>,
    #[serde(
        rename = "supportsOpenAIGrammarTools",
        skip_serializing_if = "Option::is_none"
    )]
    pub supports_openai_grammar_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_additions: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_control_format: Option<CacheControlFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_session_affinity_headers: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_affinity_format: Option<SessionAffinityFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key_mode: Option<PromptCacheKeyMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_long_cache_retention: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<SupportsTemperature>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vllm_priority: Option<f64>,
}

/// Compatibility settings for OpenAI Responses APIs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenAIResponsesCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_developer_role: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_affinity_format: Option<SessionAffinityFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key_mode: Option<PromptCacheKeyMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_long_cache_retention: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(
        rename = "supportsOpenAIGrammarTools",
        skip_serializing_if = "Option::is_none"
    )]
    pub supports_openai_grammar_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_additional_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_tool_search: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_explicit_prompt_cache_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_effort: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_max_output_tokens: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<SupportsTemperature>,
}

/// Compatibility settings for Anthropic Messages-compatible APIs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnthropicMessagesCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_eager_tool_input_streaming: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_long_cache_retention: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_session_affinity_headers: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_affinity_format: Option<AnthropicSessionAffinityFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_cache_control_on_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force_adaptive_thinking: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_empty_signature: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_effort: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_changes: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_message_threads: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_fallback_models: Option<Vec<AnthropicAllowedFallbackModel>>,
}

/// Compatibility settings for Amazon Bedrock models.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BedrockCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_replay: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<bool>,
}

/// Compatibility settings for the Mistral chat API.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MistralConversationsCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<bool>,
}

/// Compatibility settings for the Google Generative AI and Vertex APIs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoogleCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<bool>,
}

/// Compatibility settings for System One classifier APIs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemOneCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_input: Option<SystemOneImageInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_image_opt_in_header: Option<bool>,
}

/// Provider and model compatibility overrides in models.json: every API's compat fields, in the order of
/// `PROVIDER_COMPAT_SCHEMA`'s properties.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCompat {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_store: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_developer_role: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_effort: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_usage_in_streaming: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_finish_reason: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens_field: Option<MaxTokensField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_tool_result_name: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_assistant_after_tool_result: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_non_null_assistant_content: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_tools_with_tool_history: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_thinking_as_text: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_reasoning_content_on_assistant_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_format: Option<ThinkingFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_template_kwargs: Option<IndexMap<String, ChatTemplateKwargValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_template_args: Option<IndexMap<String, ChatTemplateKwargValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_router_routing: Option<OpenRouterRouting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vercel_gateway_routing: Option<VercelGatewayRouting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub zai_tool_stream: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_thinking_token_budget: Option<bool>,
    #[serde(
        rename = "supportsOpenAIGrammarTools",
        skip_serializing_if = "Option::is_none"
    )]
    pub supports_openai_grammar_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_additions: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_control_format: Option<CacheControlFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_session_affinity_headers: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_affinity_format: Option<SessionAffinityFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key_mode: Option<PromptCacheKeyMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_long_cache_retention: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<SupportsTemperature>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vllm_priority: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_additional_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_tool_search: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_explicit_prompt_cache_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_effort: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_max_output_tokens: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_eager_tool_input_streaming: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_cache_control_on_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force_adaptive_thinking: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_empty_signature: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_strict_tools: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_changes: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_message_threads: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_fallback_models: Option<Vec<AnthropicAllowedFallbackModel>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_replay: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_input: Option<SystemOneImageInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_image_opt_in_header: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supports_temperature_reads_and_writes_true() {
        let value: SupportsTemperature = serde_json::from_value(json!(true)).unwrap();
        assert_eq!(value, SupportsTemperature::Supported);
        assert_eq!(serde_json::to_value(value).unwrap(), json!(true));
    }

    #[test]
    fn supports_temperature_reads_and_writes_false() {
        let value: SupportsTemperature = serde_json::from_value(json!(false)).unwrap();
        assert_eq!(value, SupportsTemperature::Unsupported);
        assert_eq!(serde_json::to_value(value).unwrap(), json!(false));
    }

    #[test]
    fn supports_temperature_reads_and_writes_effort_none() {
        let value: SupportsTemperature = serde_json::from_str("\"effort-none\"").unwrap();
        assert_eq!(value, SupportsTemperature::EffortNone);
        assert_eq!(serde_json::to_string(&value).unwrap(), "\"effort-none\"");
    }

    #[test]
    fn supports_temperature_rejects_other_strings() {
        assert!(serde_json::from_value::<SupportsTemperature>(json!("always")).is_err());
        assert!(serde_json::from_value::<SupportsTemperature>(json!(1)).is_err());
    }

    fn names(properties: &Value) -> Vec<String> {
        properties["properties"]
            .as_object()
            .expect("properties")
            .keys()
            .cloned()
            .collect()
    }

    #[test]
    fn provider_compat_has_every_property_once_in_first_seen_order() {
        let names = names(&PROVIDER_COMPAT_SCHEMA);
        assert_eq!(names.len(), 47);
        assert_eq!(
            &names[..3],
            [
                "supportsStore",
                "supportsDeveloperRole",
                "supportsReasoningEffort"
            ]
        );
        assert_eq!(
            names.last().map(String::as_str),
            Some("sendImageOptInHeader")
        );
        assert_eq!(
            PROVIDER_COMPAT_SCHEMA["properties"]["sessionAffinityFormat"]["description"],
            "Session-affinity header format. Defaults are API-specific or auto-detected."
        );
    }

    #[test]
    fn merge_rejects_unresolved_duplicates_and_stray_overrides() {
        let group = || vec![("a", opt(bool()).into())];
        assert_eq!(
            merge_compat_properties(vec![group(), group()], vec![]),
            Err(CompatSchemaError::DuplicateRequiresOverride("a".to_owned()))
        );
        assert_eq!(
            merge_compat_properties(vec![group()], vec![("a", opt(bool()).into())])
                .unwrap_err()
                .to_string(),
            "Compatibility schema override does not resolve a duplicate property: a"
        );
    }

    #[test]
    fn provider_compat_struct_reads_every_property() {
        let names = names(&PROVIDER_COMPAT_SCHEMA);
        let value = serde_json::to_value(ProviderCompat::default()).unwrap();
        assert_eq!(value, json!({}));
        // Every field name of the struct is a schema property: an unknown name would be dropped on a round trip.
        for name in &names {
            let sample = match name.as_str() {
                "maxTokensField" => json!("max_tokens"),
                "thinkingFormat" => json!("qwen"),
                "chatTemplateKwargs" | "chatTemplateArgs" => {
                    json!({ "x": { "$var": "thinking.effort" } })
                }
                "openRouterRouting" => json!({ "sort": { "partition": null } }),
                "vercelGatewayRouting" => json!({ "only": ["a"] }),
                "thinkingTokenBudgetField" => json!("thinking_budget"),
                "cacheControlFormat" => json!("anthropic"),
                "sessionAffinityFormat" => json!("openai-nosession"),
                "promptCacheKeyMode" => json!("auto"),
                "vllmPriority" => json!(1.0),
                "allowedFallbackModels" => json!([{ "provider": "p", "model": "m", "cost": {
                    "input": 1.0, "output": 2.0, "cacheRead": 0.0, "cacheWrite": 0.0 } }]),
                "imageInput" => json!("state-image-urls"),
                "supportsTemperature" => json!("effort-none"),
                _ => json!(true),
            };
            let object = json!({ name.clone(): sample });
            let compat: ProviderCompat = pi_durable_rs_js::from_value(object.clone()).unwrap();
            assert_eq!(serde_json::to_value(&compat).unwrap(), object, "{name}");
        }
    }
}
