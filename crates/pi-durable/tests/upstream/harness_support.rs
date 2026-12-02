//! Port of packages/durable/test/harness-support.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The messages are read from JSON literals in upstream's key order, so their stored JSON keeps that order.
//! - `openHarness()`'s options are [`OpenHarnessOptions`].
//! - `addHooks()` takes the typed task and its hook map `H`, whose handlers are each optional, as `hook()` does
//!   (harness/define.rs); `Partial<HooksOf<K>>` is that map.
//! - `Installed.dispose` is a method; an install that fails panics where upstream throws.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use pi_ai::models::create_models;
use pi_ai::types::{
    AssistantContent, AssistantMessage, Message, StopReason, SystemMessage, TextOrImageContent,
    ToolResultMessage, UserMessage, UserMessageContent,
};
use pi_durable::harness::define::{SectionOptions, define_extension, define_tool, hook, section};
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AnyTask, AsToolRegistration, Extension, Harness, HarnessModels, HarnessOptions, Registry,
    RenderSection, ToolRegistration, ToolReturn,
};
use pi_durable::types::{Storage, Task};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::session_support::context;

pub fn tool(name: &str, description: Option<&str>) -> ToolRegistration {
    define_tool(ToolRegistration {
        name: name.to_owned(),
        description: description.map_or_else(|| format!("{name} tool"), str::to_owned),
        parameters: obj(Vec::<(String, Property)>::new()).into_value(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(|_, _, _| {
            async {
                Ok(ToolReturn::Result(
                    pi_durable::harness::types::ToolExecutionResult {
                        output: Some(Vec::new().into()),
                        ..Default::default()
                    },
                ))
            }
            .boxed()
        }),
        cancel: None,
    })
}

/// The options of [`open_harness`].
#[derive(Default)]
pub struct OpenHarnessOptions {
    pub registry: Option<Arc<dyn Registry>>,
    pub on_report: Option<Arc<dyn Fn(AbortReason) + Send + Sync>>,
}

/// What [`open_harness`] opened.
pub struct OpenedHarness {
    pub harness: Arc<dyn Harness>,
    pub registry: Arc<dyn Registry>,
}

/// Open a Harness with a fresh registry holding the named tools.
pub async fn open_harness(
    storage: Arc<dyn Storage>,
    tool_names: &[&str],
    options: OpenHarnessOptions,
) -> Result<OpenedHarness, AbortReason> {
    let registry = options
        .registry
        .unwrap_or_else(create_registry::<ToolRegistration>);
    if !tool_names.is_empty() {
        let mut extension = Extension::new("tools");
        extension.tools = Some(tool_names.iter().map(|name| tool(name, None)).collect());
        registry.install(Arc::new(define_extension(extension)))?;
    }
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(create_models(None)),
            identity: None,
            registry: registry.clone(),
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: options.on_report.map(|on_report| {
                Arc::new(move |report: pi_durable::types::Report| {
                    on_report(report.error);
                    Ok(())
                }) as pi_durable::harness::types::OnReport
            }),
            read_only: None,
        },
        &context(),
    )
    .await?;
    Ok(OpenedHarness { harness, registry })
}

pub fn user(text: &str) -> UserMessage {
    serde_json::from_value(json!({ "role": "user", "content": text, "timestamp": 1 }))
        .expect("a user message")
}

/// The options of [`assistant`].
#[derive(Debug, Clone, Default)]
pub struct AssistantOptions<'a> {
    pub calls: &'a [&'a str],
    pub stop_reason: Option<StopReason>,
}

pub fn assistant(text: &str, options: AssistantOptions<'_>) -> AssistantMessage {
    let calls: Vec<serde_json::Value> = options
        .calls
        .iter()
        .map(|id| {
            json!({
                "type": "toolCall",
                "id": id,
                "name": format!("tool-{id}"),
                "arguments": {},
            })
        })
        .collect();
    let stop_reason = options.stop_reason.unwrap_or(if calls.is_empty() {
        StopReason::Stop
    } else {
        StopReason::ToolUse
    });
    let mut content = vec![json!({ "type": "text", "text": text })];
    content.extend(calls);
    serde_json::from_value(json!({
        "role": "assistant",
        "content": content,
        "api": "faux",
        "provider": "faux",
        "model": "faux",
        "usage": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": stop_reason,
        "timestamp": 2,
    }))
    .expect("an assistant message")
}

pub fn tool_result(id: &str, text: Option<&str>) -> ToolResultMessage {
    let text = text.map_or_else(|| format!("result {id}"), str::to_owned);
    serde_json::from_value(json!({
        "role": "toolResult",
        "toolCallId": id,
        "toolName": format!("tool-{id}"),
        "content": [{ "type": "text", "text": text }],
        "isError": false,
        "timestamp": 3,
    }))
    .expect("a tool result message")
}

pub fn system(sections: &[(&str, Option<&str>)]) -> SystemMessage {
    let sections: serde_json::Map<String, serde_json::Value> = sections
        .iter()
        .map(|(key, text)| ((*key).to_owned(), json!(text)))
        .collect();
    serde_json::from_value(json!({
        "role": "system",
        "content": "",
        "sections": sections,
        "timestamp": 4,
    }))
    .expect("a system message")
}

/// Compact message rendering for assertions.
pub fn describe_message(message: &Message) -> String {
    match message {
        Message::User(user) => match &user.content {
            UserMessageContent::Text(text) => format!("user:{text}"),
            // `message.content as string` of an array: a template renders each block as `[object Object]`, joined.
            UserMessageContent::Blocks(blocks) => {
                format!("user:{}", vec!["[object Object]"; blocks.len()].join(","))
            }
        },
        Message::Assistant(assistant) => {
            let text = assistant.content.iter().find_map(|content| match content {
                AssistantContent::Text(text) => Some(text.text.as_str()),
                _ => None,
            });
            format!("assistant:{}", text.unwrap_or(""))
        }
        Message::ToolResult(result) => {
            let text = result.content.iter().find_map(|content| match content {
                TextOrImageContent::Text(text) => Some(text.text.as_str()),
                _ => None,
            });
            format!(
                "result:{}:{}",
                result.tool_call_id,
                if result.is_error {
                    "error"
                } else {
                    text.unwrap_or("")
                }
            )
        }
        Message::System(system) => format!(
            "system:{}",
            system
                .sections
                .as_ref()
                .map(|sections| sections.keys().cloned().collect::<Vec<_>>().join(","))
                .unwrap_or_default()
        ),
    }
}

/// Uninstalls what one of the helpers below installed.
pub struct Installed {
    dispose: Box<dyn Fn() + Send + Sync>,
}

impl Installed {
    pub fn dispose(&self) {
        (self.dispose)();
    }
}

fn install_one<T: AsToolRegistration>(
    registry: &Arc<dyn Registry<T>>,
    extension: Extension<T>,
) -> Installed {
    let extension = Arc::new(extension);
    registry
        .install(extension.clone())
        .expect("the extension installs");
    let registry = registry.clone();
    Installed {
        dispose: Box::new(move || registry.uninstall(&extension)),
    }
}

/// Install a one-tool extension named after the tool.
pub fn add_tool<T: AsToolRegistration>(
    registry: &Arc<dyn Registry<T>>,
    tool: T,
    name: Option<&str>,
) -> Installed {
    let name = name.map_or_else(
        || format!("tool:{}", tool.registration().name),
        str::to_owned,
    );
    let mut extension = Extension::new(name);
    extension.tools = Some(vec![tool]);
    install_one(registry, define_extension(extension))
}

/// Install a one-task extension named after the task.
pub fn add_task(registry: &Arc<dyn Registry>, task: AnyTask, name: Option<&str>) -> Installed {
    let name = name.map_or_else(|| format!("task:{}", task.definition.name()), str::to_owned);
    let mut extension = Extension::new(name);
    extension.tasks = Some(vec![task]);
    install_one(registry, define_extension(extension))
}

static HOOK_EXTENSIONS: AtomicUsize = AtomicUsize::new(0);

/// Install an extension with one hook registration for `task`.
pub fn add_hooks<I, S, R, H>(
    registry: &Arc<dyn Registry>,
    task: &Task<I, S, R, H>,
    handlers: H,
    name: Option<&str>,
) -> Installed
where
    H: Send + Sync + 'static,
{
    let name = name.map_or_else(
        || {
            format!(
                "hooks:{}",
                HOOK_EXTENSIONS.fetch_add(1, Ordering::SeqCst) + 1
            )
        },
        str::to_owned,
    );
    let mut extension = Extension::new(name);
    extension.hooks = Some(vec![hook(task, handlers)]);
    install_one(registry, define_extension(extension))
}

/// Install a one-section extension named after the section.
pub fn add_section<T: AsToolRegistration>(
    registry: &Arc<dyn Registry<T>>,
    key: &str,
    render: RenderSection<T>,
    options: Option<SectionOptions>,
    name: Option<&str>,
) -> Installed {
    let name = name.map_or_else(|| format!("section:{key}"), str::to_owned);
    let mut extension = Extension::new(name);
    extension.sections = Some(vec![section(key, render, options)]);
    install_one(registry, define_extension(extension))
}
