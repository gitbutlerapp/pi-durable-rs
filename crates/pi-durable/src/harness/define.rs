//! Port of packages/durable/src/harness/define.ts at upstream 0b251093e.
//!
//! Deviations from upstream: these are identity functions or plain constructors over the Rust types
//! (`harness/types.rs`), which carry no type parameters for a tool's arguments, details, or checkpoint. `hook()` takes
//! the task and its hook map `H`, whose handlers are each optional (`Partial<HooksOf<K>>`). `hookTask()` serializes
//! its typed input to JSON.

use std::sync::Arc;

use chord::json::JsonValue;
use pi_js::AbortReason;
use serde::Serialize;

use crate::harness::types::{
    AnyTask, AsToolRegistration, Extension, HookRegistration, HookTask, PromptSection,
    RenderSection, ToolRegistration, Wrap,
};
use crate::types::Task;

/// Identity function that types an extension.
pub fn define_extension<T: AsToolRegistration>(extension: Extension<T>) -> Extension<T> {
    extension
}

/// Identity function that types a tool.
pub fn define_tool(tool: ToolRegistration) -> ToolRegistration {
    tool
}

/// The options of `section()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SectionOptions {
    pub tag: Option<bool>,
}

/// A prompt section; tagged unless `tag` is false.
pub fn section<T: AsToolRegistration>(
    key: impl Into<String>,
    render: RenderSection<T>,
    options: Option<SectionOptions>,
) -> PromptSection<T> {
    PromptSection {
        key: key.into(),
        render,
        tag: options.and_then(|options| options.tag),
    }
}

/// Hook handlers for tasks with `task`'s name.
pub fn hook<I, S, R, H>(task: &Task<I, S, R, H>, handlers: H) -> HookRegistration
where
    H: Send + Sync + 'static,
{
    HookRegistration {
        task: task.definition.name.clone(),
        handlers: Arc::new(handlers),
    }
}

/// A task a hook (`afterTools`, `onYield`, `afterRun`) asks for, its input typed by the task.
pub fn hook_task<I, S, R, H>(
    task: Task<I, S, R, H>,
    input: I,
) -> Result<HookTask, serde_json::Error>
where
    I: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    S: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    R: Serialize + serde::de::DeserializeOwned + Send + Sync + 'static,
    H: Send + Sync + 'static,
{
    let input: JsonValue = serde_json::to_value(input)?;
    Ok(HookTask {
        task: AnyTask::new(task),
        input,
    })
}

/// Wrap the tool named like `tool` wherever the wrapping extension is selected. Wrappers never park: one passes `api`
/// to its base unchanged or wrapped and returns the base's park unchanged; a park of its own ends the call
/// `invalid_park`.
pub fn wrap_tool<T: AsToolRegistration>(
    tool: &T,
    wrapper: impl Fn(T) -> Result<T, AbortReason> + Send + Sync + 'static,
) -> Wrap<T> {
    Wrap::Tool {
        tool: tool.registration().name.clone(),
        wrap: Arc::new(wrapper),
    }
}

/// Wrap the section `key` wherever the wrapping extension is selected.
pub fn wrap_section<T: AsToolRegistration>(
    key: impl Into<String>,
    wrapper: impl Fn(PromptSection<T>) -> Result<PromptSection<T>, AbortReason> + Send + Sync + 'static,
) -> Wrap<T> {
    Wrap::Section {
        section: key.into(),
        wrap: Arc::new(wrapper),
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    fn render() -> RenderSection<ToolRegistration> {
        Arc::new(|_, _| async { Ok(Some("text".to_string())) }.boxed())
    }

    #[test]
    fn section_keeps_tag_only_when_given() {
        assert_eq!(section("a", render(), None).tag, None);
        assert_eq!(
            section("a", render(), Some(SectionOptions { tag: Some(false) })).tag,
            Some(false)
        );
    }

    #[test]
    fn wrap_section_targets_the_key() {
        let wrap = wrap_section::<ToolRegistration>("notes", Ok);
        assert!(matches!(wrap, Wrap::Section { section, .. } if section == "notes"));
    }
}
