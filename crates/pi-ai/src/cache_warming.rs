//! Port of packages/ai/src/cache-warming.ts at upstream 0b251093e.
//!
//! Prompt cache warming policy shared by pi's hosts: when a refresh is due, whether a request can be replayed, and
//! whether a refresh pays for itself. Hosts own the scheduling; this module owns the numbers.
//!
//! Deviations:
//! - `getCacheWarmingRequestOptions<T extends SimpleStreamOptions>` takes `SimpleStreamOptions`: Rust has no
//!   structural subtypes of it.
//! - `price()` takes the token counts as named arguments instead of a partial `Usage`.

use pi_js::abort::AbortSignal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::calculate_cost;
use crate::types::{CacheRetention, Model, SimpleStreamOptions, Usage};
use crate::utils::provider_env::get_provider_env_value;

/// Whether a refresh is sent ("warm") or warming ends until the next real request ("stop").
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheWarmingAction {
    Warm,
    Stop,
}

/// "streaming" while the agent run that sent the request is still active; "idle" after it settled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheWarmingPhase {
    Streaming,
    Idle,
}

/// Inputs and outcome of one warm-or-stop decision.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheWarmingDecision {
    pub phase: CacheWarmingPhase,
    /// Price of this refresh: a cache read of the prompt plus one output token.
    pub warm_cost: f64,
    /// Extra price of the next real request if the cache entry is lost.
    pub miss_cost: f64,
    /// Estimated chance that a real request arrives before the entry expires.
    pub continuation_probability: f64,
    /// `continuationProbability * missCost - warmCost`.
    pub expected_savings: f64,
    /// False when the prompt size or the model's prices are unknown.
    pub economics_available: bool,
    /// "warm" when `expectedSavings` is at least `CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS`.
    pub action: CacheWarmingAction,
}

/// Streaming warming never continues past this long after the real request that started it.
pub const CACHE_WARMING_MAX_AGE_MS: f64 = 60.0 * 60_000.0;

/// Idle warming uses a shorter horizon because continuation estimates become less reliable with age.
pub const CACHE_WARMING_MAX_IDLE_AGE_MS: f64 = 30.0 * 60_000.0;

/// A refresh is sent only when it is expected to save at least this many dollars.
pub const CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS: f64 = 0.05;

/// Chance that a real request arrives before the cache entry expires while the agent sits idle. Measured from our own
/// usage; per-session estimates were not better than this constant.
pub const CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY: f64 = 0.15;

/// Refresh at 90% of the TTL while preserving at least ten seconds of margin.
pub fn get_cache_warming_delay_ms(ttl_ms: f64) -> Option<f64> {
    if ttl_ms <= 10_000.0 {
        return None;
    }
    Some(f64::max(1.0, (ttl_ms * 0.9).min(ttl_ms - 10_000.0).floor()))
}

/// Lifetime of the prompt cache entry a request writes, from the model's `promptCache` tier for the retention the
/// request used. Undefined when the model has no lifetime for that tier or caching is off.
pub fn get_prompt_cache_ttl_ms(
    model: &Model,
    options: Option<&SimpleStreamOptions>,
) -> Option<f64> {
    let retention = options
        .and_then(|options| options.cache_retention)
        .unwrap_or_else(|| {
            let env = options.and_then(|options| options.env.as_ref());
            if get_provider_env_value("PI_CACHE_RETENTION", env).as_deref() == Some("long") {
                CacheRetention::Long
            } else {
                CacheRetention::Short
            }
        });
    let prompt_cache = model.prompt_cache.as_ref()?;
    let seconds = match retention {
        CacheRetention::None => return None,
        CacheRetention::Short => prompt_cache.short,
        CacheRetention::Long => prompt_cache.long,
    };
    seconds.map(|seconds| seconds * 1000.0)
}

/// Whether replaying the request with a one-token output cap leaves its cache entry untouched. Anthropic's budget-based
/// thinking (Claude models without adaptive thinking) derives `budget_tokens` from `max_tokens`; the replay would get a
/// different budget, which Anthropic keys the message cache on, and the model could still think for thousands of tokens.
pub fn is_cache_warming_replayable(model: &Model, options: Option<&SimpleStreamOptions>) -> bool {
    if options.and_then(|options| options.reasoning).is_none() || model.api != "anthropic-messages"
    {
        return true;
    }
    model
        .compat
        .as_ref()
        .and_then(|compat| compat.get("forceAdaptiveThinking"))
        == Some(&Value::Bool(true))
}

/// The options of a refresh: the request's own, capped at one output token, without retries, and without replacing the
/// conversation's provider thread state (the refresh repeats the last request).
pub fn get_cache_warming_request_options(
    options: SimpleStreamOptions,
    signal: AbortSignal,
) -> SimpleStreamOptions {
    let mut options = options;
    options.max_tokens = Some(1.0);
    options.disable_continuation = Some(true);
    options.max_retries = Some(0.0);
    options.signal = Some(signal);
    options
}

/// Decide whether refreshing the cache entry of a `promptTokens`-token request pays for itself in `phase`.
pub fn evaluate_cache_warming(
    model: &Model,
    prompt_tokens: f64,
    phase: CacheWarmingPhase,
) -> CacheWarmingDecision {
    let cache_hit_cost = price(model, 0.0, 0.0, prompt_tokens, 0.0);
    let cache_miss_cost = if model.cost.cache_write > 0.0 {
        price(model, 0.0, 0.0, 0.0, prompt_tokens)
    } else {
        price(model, prompt_tokens, 0.0, 0.0, 0.0)
    };
    let warm_cost = price(model, 0.0, 1.0, prompt_tokens, 0.0);
    let miss_cost = f64::max(0.0, cache_miss_cost - cache_hit_cost);
    let continuation_probability = if phase == CacheWarmingPhase::Idle {
        CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY
    } else {
        1.0
    };
    let economics_available =
        prompt_tokens > 0.0 && (cache_hit_cost > 0.0 || cache_miss_cost > 0.0);
    let expected_savings = continuation_probability * miss_cost - warm_cost;
    CacheWarmingDecision {
        phase,
        warm_cost,
        miss_cost,
        continuation_probability,
        expected_savings,
        economics_available,
        action: if expected_savings >= CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS {
            CacheWarmingAction::Warm
        } else {
            CacheWarmingAction::Stop
        },
    }
}

fn price(model: &Model, input: f64, output: f64, cache_read: f64, cache_write: f64) -> f64 {
    let mut usage = Usage {
        input,
        output,
        cache_read,
        cache_write,
        ..Usage::default()
    };
    calculate_cost(model, &mut usage).total
}

#[cfg(test)]
#[allow(
    clippy::field_reassign_with_default,
    reason = "the options' fields are reached through Deref"
)]
mod tests {
    use super::*;
    use crate::types::{ModelCost, ModelPromptCache};

    fn model() -> Model {
        Model {
            id: "claude".into(),
            api: "anthropic-messages".into(),
            provider: "anthropic".into(),
            reasoning: true,
            cost: ModelCost {
                input: 3.0,
                output: 15.0,
                cache_read: 0.3,
                cache_write: 3.75,
                ..ModelCost::default()
            },
            prompt_cache: Some(ModelPromptCache {
                short: Some(300.0),
                long: Some(3600.0),
            }),
            ..Model::default()
        }
    }

    #[test]
    fn delays_refreshes_to_ninety_percent_of_the_ttl_with_ten_seconds_margin() {
        assert_eq!(get_cache_warming_delay_ms(10_000.0), None);
        assert_eq!(get_cache_warming_delay_ms(300_000.0), Some(270_000.0));
        assert_eq!(get_cache_warming_delay_ms(20_000.0), Some(10_000.0));
    }

    #[test]
    fn reads_the_ttl_of_the_retention_tier() {
        let model = model();
        assert_eq!(get_prompt_cache_ttl_ms(&model, None), Some(300_000.0));
        let mut options = SimpleStreamOptions::default();
        options.cache_retention = Some(CacheRetention::Long);
        assert_eq!(
            get_prompt_cache_ttl_ms(&model, Some(&options)),
            Some(3_600_000.0)
        );
        options.cache_retention = Some(CacheRetention::None);
        assert_eq!(get_prompt_cache_ttl_ms(&model, Some(&options)), None);
        let mut env_options = SimpleStreamOptions::default();
        env_options.env = Some([("PI_CACHE_RETENTION".to_owned(), "long".to_owned())].into());
        assert_eq!(
            get_prompt_cache_ttl_ms(&model, Some(&env_options)),
            Some(3_600_000.0)
        );
    }

    #[test]
    fn budget_thinking_requests_are_not_replayable() {
        let mut model = model();
        let mut options = SimpleStreamOptions::default();
        assert!(is_cache_warming_replayable(&model, Some(&options)));
        options.reasoning = Some(crate::types::ThinkingLevel::High);
        assert!(!is_cache_warming_replayable(&model, Some(&options)));
        model.compat = Some(
            serde_json::json!({ "forceAdaptiveThinking": true })
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(is_cache_warming_replayable(&model, Some(&options)));
    }

    #[test]
    fn warms_large_prompts_and_stops_small_ones() {
        let model = model();
        let large = evaluate_cache_warming(&model, 200_000.0, CacheWarmingPhase::Streaming);
        assert!(large.economics_available);
        assert_eq!(large.action, CacheWarmingAction::Warm);
        // Hit: 0.3 * 0.2 = 0.06; miss: 3.75 * 0.2 = 0.75; warm: 0.06 + 0.000015.
        assert!((large.miss_cost - 0.69).abs() < 1e-9);
        assert!((large.warm_cost - 0.060015).abs() < 1e-9);

        let idle = evaluate_cache_warming(&model, 1_000.0, CacheWarmingPhase::Idle);
        assert_eq!(
            idle.continuation_probability,
            CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY
        );
        assert_eq!(idle.action, CacheWarmingAction::Stop);

        let empty = evaluate_cache_warming(&model, 0.0, CacheWarmingPhase::Idle);
        assert!(!empty.economics_available);
    }

    #[test]
    fn refresh_options_cap_output_and_disable_retries() {
        let signal = pi_js::abort::AbortController::new().signal().clone();
        let options =
            get_cache_warming_request_options(SimpleStreamOptions::default(), signal.clone());
        assert_eq!(options.max_tokens, Some(1.0));
        assert_eq!(options.disable_continuation, Some(true));
        assert_eq!(options.max_retries, Some(0.0));
        assert!(
            options
                .signal
                .as_ref()
                .is_some_and(|own| own.ptr_eq(&signal))
        );
    }
}
