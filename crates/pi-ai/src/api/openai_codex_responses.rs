//! Port of packages/ai/src/api/openai-codex-responses.ts at upstream 0b251093e. Task ai-codex-src: replace this stub.
//!
//! Early: `stream` and `streamSimple` are needed by ai-models-src, whose provider registers this API. Until task
//! ai-codex-src ports this file, both return a stream that ends with an error.

use crate::types::{
    AssistantMessageEventStream, Model, ProviderStreamOptions, SimpleStreamOptions,
    TranscriptContext,
};
use crate::utils::event_stream::lazy_stream;
use crate::utils::models_error::{ModelsError, ModelsErrorCode};

// early: needed by ai-models-src
fn not_ported(
    model: &Model,
    signal: Option<pi_js::abort::AbortSignal>,
) -> AssistantMessageEventStream {
    lazy_stream(
        model,
        async {
            Err(Box::new(ModelsError::new(
                ModelsErrorCode::Stream,
                "The openai-codex-responses API is not ported yet",
                None,
            )) as _)
        },
        None,
        signal,
    )
}

// early: needed by ai-models-src
pub fn stream(
    model: &Model,
    _context: &TranscriptContext,
    options: Option<ProviderStreamOptions>,
) -> AssistantMessageEventStream {
    not_ported(model, options.and_then(|options| options.signal.clone()))
}

// early: needed by ai-models-src
pub fn stream_simple(
    model: &Model,
    _context: &TranscriptContext,
    options: Option<SimpleStreamOptions>,
) -> AssistantMessageEventStream {
    not_ported(model, options.and_then(|options| options.signal.clone()))
}
