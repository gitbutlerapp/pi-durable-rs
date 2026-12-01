//! Port of packages/ai/src/providers/faux.ts at upstream 0b251093e. Task ai-faux: replace this stub.

use crate::types::{
    AssistantContent, AssistantMessage, AssistantRole, DeferredHandle, StopReason, TextContent,
    Usage, UsageCost,
};

// early: needed by ai-retry-http
const DEFAULT_API: &str = "faux";
// early: needed by ai-retry-http
const DEFAULT_PROVIDER: &str = "faux";
// early: needed by ai-retry-http
const DEFAULT_MODEL_ID: &str = "faux-1";

// early: needed by ai-retry-http
fn default_usage() -> Usage {
    Usage {
        input: 0.0,
        output: 0.0,
        cache_read: 0.0,
        cache_write: 0.0,
        total_tokens: 0.0,
        cost: UsageCost {
            input: 0.0,
            output: 0.0,
            cache_read: 0.0,
            cache_write: 0.0,
            total: 0.0,
            ..UsageCost::default()
        },
        ..Usage::default()
    }
}

// early: needed by ai-retry-http
pub type FauxContentBlock = AssistantContent;

// early: needed by ai-retry-http
pub fn faux_text(text: impl Into<String>) -> TextContent {
    TextContent::new(text)
}

/// `string | FauxContentBlock | FauxContentBlock[]`.
// early: needed by ai-retry-http
pub enum FauxAssistantContent {
    Text(String),
    Block(FauxContentBlock),
    Blocks(Vec<FauxContentBlock>),
}

// early: needed by ai-retry-http
impl From<&str> for FauxAssistantContent {
    fn from(text: &str) -> Self {
        FauxAssistantContent::Text(text.to_owned())
    }
}

// early: needed by ai-retry-http
impl From<String> for FauxAssistantContent {
    fn from(text: String) -> Self {
        FauxAssistantContent::Text(text)
    }
}

// early: needed by ai-retry-http
impl From<FauxContentBlock> for FauxAssistantContent {
    fn from(block: FauxContentBlock) -> Self {
        FauxAssistantContent::Block(block)
    }
}

// early: needed by ai-retry-http
impl From<Vec<FauxContentBlock>> for FauxAssistantContent {
    fn from(blocks: Vec<FauxContentBlock>) -> Self {
        FauxAssistantContent::Blocks(blocks)
    }
}

// early: needed by ai-retry-http
fn normalize_faux_assistant_content(content: FauxAssistantContent) -> Vec<FauxContentBlock> {
    match content {
        FauxAssistantContent::Text(text) => vec![AssistantContent::Text(faux_text(text))],
        FauxAssistantContent::Block(block) => vec![block],
        FauxAssistantContent::Blocks(blocks) => blocks,
    }
}

/// The options of `fauxAssistantMessage`.
// early: needed by ai-retry-http
#[derive(Clone, Debug, Default)]
pub struct FauxAssistantMessageOptions {
    pub stop_reason: Option<StopReason>,
    pub deferred: Option<DeferredHandle>,
    pub error_message: Option<String>,
    pub response_id: Option<String>,
    pub timestamp: Option<f64>,
}

// early: needed by ai-retry-http
pub fn faux_assistant_message(
    content: impl Into<FauxAssistantContent>,
    options: FauxAssistantMessageOptions,
) -> AssistantMessage {
    AssistantMessage {
        role: AssistantRole::default(),
        content: normalize_faux_assistant_content(content.into()),
        api: DEFAULT_API.to_owned(),
        provider: DEFAULT_PROVIDER.to_owned(),
        model: DEFAULT_MODEL_ID.to_owned(),
        usage: default_usage(),
        stop_reason: options.stop_reason.unwrap_or(StopReason::Stop),
        deferred: options.deferred,
        error_message: options.error_message,
        response_id: options.response_id,
        timestamp: options.timestamp.unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
        }),
        ..AssistantMessage::default()
    }
}
