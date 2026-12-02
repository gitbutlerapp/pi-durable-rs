//! Port of packages/ai/src/api/simple-options.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `ThinkingBudgets` fields are `Option`s, so a custom budget set to `undefined` keeps the default budget, where
//!   upstream's spread would replace it with `undefined`.
//! - `adjustMaxTokensForThinking` returns an [`AdjustedMaxTokens`] for upstream's `{ maxTokens, thinkingBudget }`.

use crate::models::clamp_thinking_level;
use crate::types::{
    Model, ModelThinkingLevel, ProviderRequestOptions, SamplingParams, SimpleStreamOptions,
    StreamOptions, ThinkingBudgets, ThinkingLevel, TranscriptContext,
};
use crate::utils::estimate::estimate_context_tokens;

const CONTEXT_SAFETY_TOKENS: f64 = 4096.0;
// OpenRouter counts the input with its own tokenizer and rejects input + max_tokens above the
// window before routing. It counted prose up to 12% above the provider's count (#10497).
const CONTEXT_SAFETY_RATIO: f64 = 0.15;
// The 15% margin is kept only while it leaves at least this much output. Otherwise (a nearly full
// large window, or any small window such as a 32k local model) only the fixed margin is kept, and
// output is capped at this size so an OpenRouter overcount still fits for a while before compaction.
const MIN_OUTPUT_WITH_RATIO_MARGIN: f64 = 32768.0;
const MIN_MAX_TOKENS: f64 = 1.0;

/// Fit maxTokens into the context window, leaving room for the input being counted higher than estimated.
pub fn clamp_max_tokens_to_context(
    model: &Model,
    context: &TranscriptContext,
    max_tokens: f64,
) -> f64 {
    if model.context_window <= 0.0 {
        return MIN_MAX_TOKENS.max(max_tokens);
    }
    let input = estimate_context_tokens(context).tokens;
    let margin = CONTEXT_SAFETY_TOKENS.max((input * CONTEXT_SAFETY_RATIO).ceil());
    let mut room = model.context_window - input - margin;
    if room < MIN_OUTPUT_WITH_RATIO_MARGIN {
        room =
            MIN_OUTPUT_WITH_RATIO_MARGIN.min(model.context_window - input - CONTEXT_SAFETY_TOKENS);
    }
    max_tokens.min(MIN_MAX_TOKENS.max(room))
}

pub fn resolve_sampling_params(
    model: &Model,
    thinking_level: ModelThinkingLevel,
    request_params: Option<&SamplingParams>,
) -> Option<SamplingParams> {
    let effective_thinking_level = clamp_thinking_level(model, thinking_level);
    let thinking_level_params = model
        .sampling_params_by_thinking_level
        .as_ref()
        .and_then(|params| params.get(&effective_thinking_level));
    if model.sampling_params.is_none()
        && thinking_level_params.is_none()
        && request_params.is_none()
    {
        return None;
    }
    let mut merged = SamplingParams::new();
    for params in [
        model.sampling_params.as_ref(),
        thinking_level_params,
        request_params,
    ]
    .into_iter()
    .flatten()
    {
        for (key, value) in params {
            merged.insert(key.clone(), value.clone());
        }
    }
    Some(merged)
}

/// A `ThinkingLevel` as the `ModelThinkingLevel` of the same name.
fn model_thinking_level(level: ThinkingLevel) -> ModelThinkingLevel {
    match level {
        ThinkingLevel::Minimal => ModelThinkingLevel::Minimal,
        ThinkingLevel::Low => ModelThinkingLevel::Low,
        ThinkingLevel::Medium => ModelThinkingLevel::Medium,
        ThinkingLevel::High => ModelThinkingLevel::High,
        ThinkingLevel::Xhigh => ModelThinkingLevel::Xhigh,
        ThinkingLevel::Max => ModelThinkingLevel::Max,
    }
}

pub fn build_base_options(
    model: &Model,
    context: &TranscriptContext,
    options: Option<&SimpleStreamOptions>,
    api_key: Option<&str>,
) -> StreamOptions {
    let sampling_params = resolve_sampling_params(
        model,
        options
            .and_then(|options| options.reasoning)
            .map_or(ModelThinkingLevel::Off, model_thinking_level),
        options.and_then(|options| options.sampling_params.as_ref()),
    );
    StreamOptions {
        base: ProviderRequestOptions {
            signal: options.and_then(|options| options.signal.clone()),
            telemetry: options.and_then(|options| options.telemetry.clone()),
            api_key: api_key
                .filter(|api_key| !api_key.is_empty())
                .map(str::to_owned)
                .or_else(|| options.and_then(|options| options.api_key.clone())),
            fetch: options.and_then(|options| options.fetch.clone()),
            env: options.and_then(|options| options.env.clone()),
            on_payload: options.and_then(|options| options.on_payload.clone()),
            on_response: options.and_then(|options| options.on_response.clone()),
            headers: options.and_then(|options| options.headers.clone()),
            identity: options.and_then(|options| options.identity.clone()),
            timeout_ms: options.and_then(|options| options.timeout_ms),
            max_retries: options.and_then(|options| options.max_retries),
            max_retry_delay_ms: options.and_then(|options| options.max_retry_delay_ms),
        },
        temperature: options.and_then(|options| options.temperature),
        sampling_params,
        max_tokens: Some(clamp_max_tokens_to_context(
            model,
            context,
            options
                .and_then(|options| options.max_tokens)
                .unwrap_or(model.max_tokens),
        )),
        transport: options.and_then(|options| options.transport),
        cache_retention: options.and_then(|options| options.cache_retention),
        session_id: options.and_then(|options| options.session_id.clone()),
        disable_continuation: options.and_then(|options| options.disable_continuation),
        on_provider_stream_event: options
            .and_then(|options| options.on_provider_stream_event.clone()),
        websocket_connect_timeout_ms: options
            .and_then(|options| options.websocket_connect_timeout_ms),
        metadata: options.and_then(|options| options.metadata.clone()),
    }
}

/// Tokens always left for the answer when a thinking budget shares the response ceiling.
pub const MIN_ANSWER_TOKENS: f64 = 1024.0;

pub const DEFAULT_THINKING_BUDGETS: ThinkingBudgets = ThinkingBudgets {
    minimal: Some(1024.0),
    low: Some(2048.0),
    medium: Some(8192.0),
    high: Some(16384.0),
};

pub fn clamp_reasoning(effort: Option<ThinkingLevel>) -> Option<ThinkingLevel> {
    match effort {
        Some(ThinkingLevel::Xhigh | ThinkingLevel::Max) => Some(ThinkingLevel::High),
        effort => effort,
    }
}

pub fn thinking_budget_for_level(
    reasoning_level: ThinkingLevel,
    custom_budgets: Option<&ThinkingBudgets>,
) -> f64 {
    let custom = custom_budgets.cloned().unwrap_or_default();
    let budgets = ThinkingBudgets {
        minimal: custom.minimal.or(DEFAULT_THINKING_BUDGETS.minimal),
        low: custom.low.or(DEFAULT_THINKING_BUDGETS.low),
        medium: custom.medium.or(DEFAULT_THINKING_BUDGETS.medium),
        high: custom.high.or(DEFAULT_THINKING_BUDGETS.high),
    };
    let budget = match clamp_reasoning(Some(reasoning_level)).unwrap_or(ThinkingLevel::High) {
        ThinkingLevel::Minimal => budgets.minimal,
        ThinkingLevel::Low => budgets.low,
        ThinkingLevel::Medium => budgets.medium,
        ThinkingLevel::High | ThinkingLevel::Xhigh | ThinkingLevel::Max => budgets.high,
    };
    budget.unwrap_or(f64::NAN)
}

/// Cap a thinking budget so at least MIN_ANSWER_TOKENS remain under a shared response ceiling.
pub fn clamp_thinking_budget_to_answer_room(thinking_budget: f64, ceiling: f64) -> f64 {
    thinking_budget.min(0.0_f64.max(ceiling - MIN_ANSWER_TOKENS))
}

/// `{ maxTokens, thinkingBudget }` of [`adjust_max_tokens_for_thinking`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AdjustedMaxTokens {
    pub max_tokens: f64,
    pub thinking_budget: f64,
}

pub fn adjust_max_tokens_for_thinking(
    // Undefined means no explicit caller cap. Use the model cap and fit thinking inside it.
    base_max_tokens: Option<f64>,
    model_max_tokens: f64,
    reasoning_level: ThinkingLevel,
    custom_budgets: Option<&ThinkingBudgets>,
) -> AdjustedMaxTokens {
    let mut thinking_budget = thinking_budget_for_level(reasoning_level, custom_budgets);
    let max_tokens = match base_max_tokens {
        None => model_max_tokens,
        Some(base_max_tokens) => (base_max_tokens + thinking_budget).min(model_max_tokens),
    };

    if max_tokens <= thinking_budget {
        thinking_budget = clamp_thinking_budget_to_answer_room(thinking_budget, max_tokens);
    }

    AdjustedMaxTokens {
        max_tokens,
        thinking_budget,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::types::Context;
    use crate::utils::transcript::normalize_context;

    fn model(fields: Value) -> Model {
        let mut model = json!({
            "id": "custom-model",
            "name": "Custom Model",
            "api": "openai-completions",
            "provider": "custom-provider",
            "baseUrl": "http://127.0.0.1:9/v1",
            "reasoning": false,
            "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "contextWindow": 128000,
            "maxTokens": 16384,
        });
        for (key, value) in fields.as_object().unwrap() {
            model[key] = value.clone();
        }
        serde_json::from_value(model).unwrap()
    }

    fn sampling(
        model: &Model,
        reasoning: Option<ThinkingLevel>,
        sampling_params: Option<Value>,
    ) -> Option<Value> {
        let mut options = SimpleStreamOptions {
            reasoning,
            ..SimpleStreamOptions::default()
        };
        options.sampling_params = sampling_params.map(|params| params.as_object().unwrap().clone());
        options.api_key = Some("from-options".to_owned());
        let context = normalize_context(&Context::default());
        let base = build_base_options(model, &context, Some(&options), Some(""));
        assert_eq!(base.api_key.as_deref(), Some("from-options"));
        base.sampling_params.map(Value::Object)
    }

    // The streamSimple cases of sampling-options.test.ts, at the level of the options streamSimple builds.
    #[test]
    fn resolves_sampling_params_as_stream_simple_sends_them() {
        assert_eq!(sampling(&model(json!({})), None, None), None);
        assert_eq!(
            sampling(&model(json!({})), None, Some(json!({ "top_p": 0.5 }))),
            Some(json!({ "top_p": 0.5 }))
        );
        let by_level = model(json!({
            "samplingParams": { "temperature": 1, "top_p": 0.95 },
            "reasoning": true,
            "thinkingLevelMap": { "low": null, "medium": null },
            "samplingParamsByThinkingLevel": { "high": { "temperature": 0.8, "top_k": 64 } },
        }));
        assert_eq!(
            sampling(&by_level, Some(ThinkingLevel::Low), None),
            Some(json!({ "temperature": 0.8, "top_p": 0.95, "top_k": 64 }))
        );
        let off =
            model(json!({ "samplingParamsByThinkingLevel": { "off": { "temperature": 0.7 } } }));
        assert_eq!(
            sampling(&off, None, None),
            Some(json!({ "temperature": 0.7 }))
        );
        let low = model(json!({
            "reasoning": true,
            "samplingParamsByThinkingLevel": { "low": { "temperature": 0.6, "top_p": 0.95 } },
        }));
        assert_eq!(
            sampling(
                &low,
                Some(ThinkingLevel::Low),
                Some(json!({ "top_p": 0.5 }))
            ),
            Some(json!({ "temperature": 0.6, "top_p": 0.5 }))
        );
    }

    #[test]
    fn fits_thinking_budgets_under_the_response_ceiling() {
        assert_eq!(
            adjust_max_tokens_for_thinking(Some(4096.0), 32000.0, ThinkingLevel::Medium, None),
            AdjustedMaxTokens {
                max_tokens: 12288.0,
                thinking_budget: 8192.0
            }
        );
        assert_eq!(
            adjust_max_tokens_for_thinking(None, 8000.0, ThinkingLevel::Max, None),
            AdjustedMaxTokens {
                max_tokens: 8000.0,
                thinking_budget: 6976.0
            }
        );
        let custom = ThinkingBudgets {
            low: Some(100.0),
            ..ThinkingBudgets::default()
        };
        assert_eq!(
            thinking_budget_for_level(ThinkingLevel::Low, Some(&custom)),
            100.0
        );
        assert_eq!(
            thinking_budget_for_level(ThinkingLevel::Minimal, Some(&custom)),
            1024.0
        );
        assert_eq!(
            clamp_reasoning(Some(ThinkingLevel::Xhigh)),
            Some(ThinkingLevel::High)
        );
        assert_eq!(clamp_reasoning(None), None);
    }
}
