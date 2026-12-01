//! Port of packages/ai/src/api/simple-options.ts at upstream 0b251093e. Task ai-api-shared: replace this stub.

use crate::types::{Model, TranscriptContext};
use crate::utils::estimate::estimate_context_tokens;

// early: needed by ai-streaming-json
const CONTEXT_SAFETY_TOKENS: f64 = 4096.0;
// OpenRouter counts the input with its own tokenizer and rejects input + max_tokens above the
// window before routing. It counted prose up to 12% above the provider's count (#10497).
// early: needed by ai-streaming-json
const CONTEXT_SAFETY_RATIO: f64 = 0.15;
// The 15% margin is kept only while it leaves at least this much output. Otherwise (a nearly full
// large window, or any small window such as a 32k local model) only the fixed margin is kept, and
// output is capped at this size so an OpenRouter overcount still fits for a while before compaction.
// early: needed by ai-streaming-json
const MIN_OUTPUT_WITH_RATIO_MARGIN: f64 = 32768.0;
// early: needed by ai-streaming-json
const MIN_MAX_TOKENS: f64 = 1.0;

/// Fit maxTokens into the context window, leaving room for the input being counted higher than estimated.
// early: needed by ai-streaming-json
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
